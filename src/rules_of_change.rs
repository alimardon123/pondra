//! The rules of change (step 11, G1; redesign.md's step-11 row): how each kind of plan node takes a change of its input,
//! and which aggregates add up, in the registry (`ChangeRules`), so an extension's node or aggregate brings its own; and a
//! view's way from a walk of its plan (`way`): kept from each change (row by row, or adding up), by key, or run whole,
//! and why, in the words `pondra.flows.reason` says. `views::made` asks `way`; its tests hold it to what made picks.
use crate::registry::{Registry, Section};
use crate::store::TableMeta; // (G1a-1b)
use crate::views::View; // (G1a-1b)
use datafusion::common::tree_node::{TreeNodeRecursion, TreeNodeVisitor};
use datafusion::catalog::TableProvider;
use datafusion::common::{Column, TableReference};
use datafusion::logical_expr::{Aggregate, Distinct, Expr, JoinType, LogicalPlan};
use std::collections::BTreeMap; // (G1a-1b)
use crate::rerun::scans;
use std::sync::Arc;

/// How a plan node takes a change of its input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rule {
    /// Row by row: a changed row's own rows (a scan, SELECT, WHERE, UNION ALL, unnest).
    OnChange,
    /// Adds up: partial rows merged as they are read (`finish::merged`), a change's old rows taken back (a GROUP BY of
    /// aggregates that add up, DISTINCT).
    AddsUp,
    /// The join rule: a write to one table read through the joins, the rows it adds or takes away (`delta`: an outer join's
    /// NULL-padded rows too), and the keys they touch worked out again (`rerun::after_writes`, gated by `plain_joins`); a
    /// row view with its source on an outer join's NULL side runs whole; a windows view joined on its keys takes them from
    /// each table's changed rows (`rerun::touched`).
    Join,
    /// By key: the keys a change touches worked out again (a window, an aggregate that needs every row of its group).
    ByKey,
    /// First rows (`top.rs`): each key's first n, or the first n of all, kept from the change while rows are only added; a
    /// delete or an update works the keys it touches out again, or the whole query. A node's rule only: the ORDER BY and
    /// LIMIT, or the ranking window, of a view `way` finds keeps first rows (`topped`, why `Top::said`); such a view's own
    /// rule is ByKey or Whole.
    Top,
    /// Whole: the query run again (ORDER BY, LIMIT, a subquery, DISTINCT ON).
    Whole,
}

/// A kind of plan node's rule.
pub struct NodeRule {
    /// Its kind, as `kind` names a node ("filter", "inner join"); an extension's node by its name.
    pub kind: &'static str,
    pub rule: Rule,
    /// How a reason names it: "a window function over t looks across its rows".
    pub words: &'static str,
    /// The extension that adds it.
    pub extension: &'static str,
}

/// An aggregate that adds up: a view's table keeps its partial rows as they come, as `kept` says (`views::merges` merges
/// its column, `finish::split` reads its answer from it). One with no entry needs every row of its group: kept by key.
pub struct AggregateRule {
    /// Its names: the first is the one a message gives, the others SQL's other names for it.
    pub names: &'static [&'static str],
    pub kept: Partial,
    /// The extension that adds it.
    pub extension: &'static str,
}

/// How a view's table keeps an aggregate (`AggregateRule::kept`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Partial {
    /// Its own column, merged as `finish::merged` merges this kind: count, sum, min and max.
    Merged(&'static str),
    /// Another aggregate's column: bool_and keeps min's, bool_or max's.
    As(&'static str),
    /// An average: the query's own state (`fvar::MEAN_PARTS`), or a sum and a count.
    Average,
    /// A variance, of a sample or of the population (`pop`), or its square root (`root`): the query's own state
    /// (`fvar::VAR_PARTS`), or its moments (`finish::MOMENTS`).
    Spread { pop: bool, root: bool },
    /// A state a split writes, merged as itself under its own name: no query names it.
    State,
    /// A sketch: its column is the call renamed `partial` (same argument and FILTER), merged as `merge`, and its answer
    /// `finish` of that column (and of the percentile asked for: `finish::percentile`). It can't be taken back, so a change works the groups it touched out again
    /// (`views::subtracts`), as for a min or a max.
    Sketch { partial: &'static str, merge: &'static str, finish: &'static str },
}

impl Partial {
    /// Kept in counts, sums, mins and maxes only (`finish::split` with no parts): what a whole-table rule's running
    /// total keeps (`rules::whole`; a variance's moments aren't among them).
    pub fn totals(self) -> bool { matches!(self, Partial::Merged("count" | "sum" | "min" | "max") | Partial::As(_) | Partial::Average) }
}

/// The registry's section of change rules: each node kind's rule once, each aggregate that adds up once. An extension
/// adds its node's (`LogicalPlan::Extension`, by its name) and its aggregates' in its `register`; a node with no entry
/// is run whole.
#[derive(Default)]
pub struct ChangeRules {
    nodes: Vec<&'static NodeRule>,
    aggregates: Vec<&'static AggregateRule>,
}

impl Section for ChangeRules {
    const NAME: &'static str = "change rules";

    // (two rules for one kind or one aggregate: the second would never be read; an extension's aggregate, which
    // `views::merges` and `finish::split` don't know yet: its view would run whole where without an entry it is by key)
    fn check(&self, _: &Registry) -> Result<(), String> {
        for (i, n) in self.nodes.iter().enumerate() {
            if let Some(o) = self.nodes[..i].iter().find(|o| o.kind == n.kind) {
                return Err(format!("{} has two rules ({} and {})", n.kind, o.extension, n.extension));
            }
        }
        for (i, a) in self.aggregates.iter().enumerate() {
            if let Some((o, name)) = self.aggregates[..i].iter().find_map(|o| Some((o, *a.names.iter().find(|n| o.names.contains(n))?))) {
                return Err(format!("{name}() has two rules ({} and {})", o.extension, a.extension));
            }
            if a.extension != "engine" {
                return Err(format!("{}() from {}: a view's table can't merge an extension's aggregate yet (the engine proves how its partial rows add up)", a.names[0], a.extension));
            }
        }
        Ok(())
    }
}

impl ChangeRules {
    /// The registry's change rules: the one table every reader of an aggregate's rule reads.
    pub fn get() -> &'static ChangeRules { crate::registry::get().section::<ChangeRules>() }
    /// One more node kind's rule.
    pub fn add_node(&mut self, n: &'static NodeRule) { self.nodes.push(n) }
    /// One more aggregate that adds up.
    pub fn add_aggregate(&mut self, a: &'static AggregateRule) { self.aggregates.push(a) }
    /// The rule of nodes of `kind`.
    pub fn node(&self, kind: &str) -> Option<&'static NodeRule> { self.nodes.iter().copied().find(|n| n.kind == kind) }
    /// Aggregate `name`'s entry (by any of its names, in lower case), if it adds up.
    pub fn aggregate(&self, name: &str) -> Option<&'static AggregateRule> { self.aggregates.iter().copied().find(|a| a.names.contains(&name)) }

    /// The lake format a node needs to plan a view of `plan`, where it aggregates into sketches (`Partial::Sketch`, or one merged
    /// as those are): `format::SKETCHES` for a distinct count's, `format::QUANTILES` for a percentile's. None: it keeps none.
    pub fn sketched(&self, plan: &LogicalPlan) -> Option<u32> {
        use datafusion::common::tree_node::TreeNodeRecursion;
        let mut needs = None;
        let mut of = |x: &Expr| -> datafusion::common::Result<TreeNodeRecursion> {
            if let Expr::AggregateFunction(f) = x {
                needs = needs.max(match self.aggregate(f.func.name()).map(|a| a.kept) {
                    Some(Partial::Sketch { merge: "hll_combine", .. } | Partial::Merged("hll_combine")) => Some(crate::format::SKETCHES),
                    Some(Partial::Sketch { .. } | Partial::Merged("approx_percentile_combine")) => Some(crate::format::QUANTILES),
                    _ => None,
                });
            }
            Ok(TreeNodeRecursion::Continue)
        };
        let _ = crate::optimize::own_steps_seen(plan, &mut |p| {
            if let LogicalPlan::Aggregate(a) = p {
                for e in &a.aggr_expr {
                    crate::optimize::expr_seen(e, &mut of)?;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        needs
    }

    /// The aggregates a view keeps as rows arrive, by their first names, as a message lists them: "count, sum, … and bool_or".
    pub fn kept(&self) -> String { self.listed(|k| k != Partial::State) }
    /// Those a whole-table rule's running total keeps (`Partial::totals`), as a message lists them.
    pub fn totals(&self) -> String { self.listed(Partial::totals) }

    fn listed(&self, which: fn(Partial) -> bool) -> String {
        let names: Vec<&str> = self.aggregates.iter().filter(|a| which(a.kept)).map(|a| a.names[0]).collect();
        match names.split_last() {
            Some((last, [])) => last.to_string(),
            Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
            None => String::new(),
        }
    }

    /// The first of an aggregate node's aggregates that needs every row of its group, in a node's `why` words
    /// ("median() needs every row of a group"): one with DISTINCT or an ORDER BY, or with no entry here.
    pub fn needs_every_row(&self, a: &Aggregate) -> Option<String> {
        a.aggr_expr.iter().find_map(|e| match e.clone().unalias_nested().data {
            Expr::AggregateFunction(f) if f.params.distinct => Some(format!("{}(DISTINCT …) needs every row of a group", f.func.name())),
            Expr::AggregateFunction(f) if self.aggregate(f.func.name()).is_none() || !f.params.order_by.is_empty() => Some(format!("{}() needs every row of a group", f.func.name())),
            _ => None,
        })
    }
}

/// The core's rules, added by the engine (`engine::ENGINE`).
pub fn register(r: &mut Registry) {
    let rules = r.section_mut::<ChangeRules>();
    NODES.iter().for_each(|n| rules.add_node(n));
    AGGREGATES.iter().for_each(|a| rules.add_aggregate(a));
}

/// The core's node rules: every kind `kind` names. `words` are how `across` names a node that looks across its
/// source's rows.
static NODES: &[NodeRule] = &[
    NodeRule { kind: "scan", rule: Rule::OnChange, words: "FROM", extension: "engine" },
    NodeRule { kind: "projection", rule: Rule::OnChange, words: "SELECT", extension: "engine" },
    NodeRule { kind: "filter", rule: Rule::OnChange, words: "WHERE", extension: "engine" },
    NodeRule { kind: "alias", rule: Rule::OnChange, words: "AS", extension: "engine" },
    NodeRule { kind: "union", rule: Rule::OnChange, words: "UNION ALL", extension: "engine" },
    NodeRule { kind: "unnest", rule: Rule::OnChange, words: "unnest", extension: "engine" },
    NodeRule { kind: "values", rule: Rule::OnChange, words: "VALUES", extension: "engine" },
    NodeRule { kind: "empty", rule: Rule::OnChange, words: "a SELECT with no FROM", extension: "engine" },
    NodeRule { kind: "recursive", rule: Rule::OnChange, words: "WITH RECURSIVE", extension: "engine" }, // (its terms' rows as UNION ALL's, each of their nodes by its own rule)
    NodeRule { kind: "inner join", rule: Rule::Join, words: "JOIN", extension: "engine" },
    NodeRule { kind: "left join", rule: Rule::Join, words: "LEFT JOIN", extension: "engine" },
    NodeRule { kind: "right join", rule: Rule::Join, words: "RIGHT JOIN", extension: "engine" },
    NodeRule { kind: "full join", rule: Rule::Join, words: "FULL JOIN", extension: "engine" },
    NodeRule { kind: "semi join", rule: Rule::Join, words: "SEMI JOIN", extension: "engine" },
    NodeRule { kind: "anti join", rule: Rule::Join, words: "ANTI JOIN", extension: "engine" },
    NodeRule { kind: "as-of join", rule: Rule::OnChange, words: "ASOF JOIN", extension: "engine" }, // (each row looked up as of its own time, as it arrives: `asof.rs`)
    NodeRule { kind: "aggregate", rule: Rule::AddsUp, words: "a GROUP BY under it", extension: "engine" }, // (by key when one of its aggregates needs every row: `needs_every_row`)
    NodeRule { kind: "distinct", rule: Rule::AddsUp, words: "DISTINCT", extension: "engine" }, // (a GROUP BY of what it selects, with a count: M18c2)
    NodeRule { kind: "distinct on", rule: Rule::Whole, words: "DISTINCT", extension: "engine" },
    NodeRule { kind: "window", rule: Rule::ByKey, words: "a window function", extension: "engine" },
    NodeRule { kind: "sort", rule: Rule::Whole, words: "ORDER BY or LIMIT", extension: "engine" },
    NodeRule { kind: "limit", rule: Rule::Whole, words: "ORDER BY or LIMIT", extension: "engine" },
    NodeRule { kind: "subquery", rule: Rule::Whole, words: "a subquery", extension: "engine" },
    NodeRule { kind: "repartition", rule: Rule::OnChange, words: "DISTRIBUTE BY", extension: "engine" }, // (rows spread by a column, each row its own)
    NodeRule { kind: "other", rule: Rule::Whole, words: "a statement", extension: "engine" }, // (a node a SELECT never plans: DML, DDL, EXPLAIN)
];

/// The aggregates a view's table keeps as rows arrive, each once, with every name SQL has for it: the one list
/// `views::merges`, `finish::split` and a plan's rules read.
static AGGREGATES: &[AggregateRule] = &[
    AggregateRule { names: &["count"], kept: Partial::Merged("count"), extension: "engine" },
    AggregateRule { names: &["sum"], kept: Partial::Merged("sum"), extension: "engine" },
    AggregateRule { names: &["avg", "mean"], kept: Partial::Average, extension: "engine" },
    AggregateRule { names: &["min"], kept: Partial::Merged("min"), extension: "engine" },
    AggregateRule { names: &["max"], kept: Partial::Merged("max"), extension: "engine" },
    AggregateRule { names: &["stddev", "stddev_samp", "std"], kept: Partial::Spread { pop: false, root: true }, extension: "engine" },
    AggregateRule { names: &["stddev_pop"], kept: Partial::Spread { pop: true, root: true }, extension: "engine" },
    AggregateRule { names: &["variance", "var", "var_samp", "var_sample"], kept: Partial::Spread { pop: false, root: false }, extension: "engine" },
    AggregateRule { names: &["var_pop", "var_population"], kept: Partial::Spread { pop: true, root: false }, extension: "engine" },
    AggregateRule { names: &["bool_and"], kept: Partial::As("min"), extension: "engine" },
    AggregateRule { names: &["bool_or"], kept: Partial::As("max"), extension: "engine" },
    // (a distinct count's sketch, `hll.rs`: states union exactly, in any order or split)
    AggregateRule { names: &["approx_distinct"], kept: Partial::Sketch { partial: "hll_accumulate", merge: "hll_combine", finish: "hll_estimate" }, extension: "engine" },
    AggregateRule { names: &["hll_accumulate"], kept: Partial::Merged("hll_combine"), extension: "engine" },
    AggregateRule { names: &["hll_combine"], kept: Partial::Merged("hll_combine"), extension: "engine" },
    // (a percentile's sketch, `quantile_sketch.rs`: a function of the values alone, so states merge exactly too)
    AggregateRule { names: &["approx_percentile_cont", "approx_median"], kept: Partial::Sketch { partial: "approx_percentile_accumulate", merge: "approx_percentile_combine", finish: "approx_percentile_estimate" }, extension: "engine" },
    AggregateRule { names: &["approx_percentile_accumulate"], kept: Partial::Merged("approx_percentile_combine"), extension: "engine" },
    AggregateRule { names: &["approx_percentile_combine"], kept: Partial::Merged("approx_percentile_combine"), extension: "engine" },
    AggregateRule { names: &[crate::finish::MOMENTS], kept: Partial::State, extension: "engine" },
    AggregateRule { names: &[crate::fvar::MEAN_PARTS], kept: Partial::State, extension: "engine" },
    AggregateRule { names: &[crate::fvar::VAR_PARTS], kept: Partial::State, extension: "engine" },
];

/// Each node of `plan`, top down, subqueries included (`visit_with_subqueries`, as `across` walks), with its rule; `of`
/// is the view's source, which `Node::reads` marks. A scan of no name (`?table?`) whose nearest alias names `of` reads it
/// too: a table read through `query::named` (a column renamed, dropped, moved or read as another type) is its plan inlined
/// under its name, over such a scan, which is its source's, not another table's. Only the scan: the other nodes of a plan
/// inlined under `of`'s name (a written table's rows then and now, `rerun::after_writes`) keep their own reads, which
/// `across` and `topped` choose a view's way by.
fn walk(rules: &ChangeRules, plan: &LogicalPlan, of: &TableReference) -> Vec<Node> {
    struct Walk<'a> {
        rules: &'a ChangeRules,
        of: &'a TableReference,
        nodes: Vec<Node>,
        /// The aliases the walk is under, innermost last: whether each names `of`.
        aliases: Vec<bool>,
    }
    impl<'n> TreeNodeVisitor<'n> for Walk<'_> {
        type Node = LogicalPlan;
        fn f_down(&mut self, n: &'n LogicalPlan) -> datafusion::common::Result<TreeNodeRecursion> {
            let mut node = ruled(n, self.rules, self.of);
            match n {
                LogicalPlan::TableScan(s) if s.table_name.table() == datafusion::logical_expr::UNNAMED_TABLE => node.reads |= self.aliases.last() == Some(&true),
                LogicalPlan::SubqueryAlias(_) => self.aliases.push(crate::rerun::names(n, self.of)),
                _ => {}
            }
            self.nodes.push(node);
            Ok(TreeNodeRecursion::Continue)
        }
        fn f_up(&mut self, n: &'n LogicalPlan) -> datafusion::common::Result<TreeNodeRecursion> {
            if let LogicalPlan::SubqueryAlias(_) = n {
                self.aliases.pop();
            }
            Ok(TreeNodeRecursion::Continue)
        }
    }
    let mut w = Walk { rules, of, nodes: vec![], aliases: vec![] };
    let _ = plan.visit_with_subqueries(&mut w);
    w.nodes
}

/// A node of a view's plan, with its rule (`walk`).
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    /// Its kind (`kind`).
    pub kind: String,
    pub rule: Rule,
    /// Why its rule isn't its kind's, in today's words: an aggregate that needs every row ("median() needs every row
    /// of a group"), or first rows kept from the change (`Top::said`).
    pub why: Option<String>,
    /// How a reason names it: its entry's `words`, or its kind when it has none.
    pub words: String,
    /// It reads the view's source: a scan of it, itself or under it, or a scan of no name its nearest alias names (`walk`).
    pub reads: bool,
    /// It is a step of a table's own plan, which no query wrote (`inlined`).
    pub inlined: bool,
}

/// Is `n` a step of a table's own plan inlined under its name (`query::named`: its columns as SQL has them, a keyed table's delete
/// markers left out), over its scan of no name? Its name's alias is one too: the scan alone says the table.
pub(crate) fn inlined(n: &LogicalPlan) -> bool {
    let unnamed = |p: &LogicalPlan| p.schema().iter().any(|(q, _)| q.is_some_and(|q| q.table() == datafusion::logical_expr::UNNAMED_TABLE));
    match n {
        LogicalPlan::SubqueryAlias(_) | LogicalPlan::Projection(_) | LogicalPlan::Filter(_) => {
            n.inputs().iter().any(|i| unnamed(i) || (!matches!(i, LogicalPlan::SubqueryAlias(_)) && inlined(i)))
        }
        _ => false,
    }
}

impl Node {
    /// The node as a view's `how` says it (G1f: `pondra.flows.how`, EXPLAIN CREATE's `node` rows): its kind (a scan, of
    /// the view's source or of another table: no table's name, which a rename would leave behind), its rule, why its
    /// rule isn't its kind's, and what each changed row costs it where the rule has a cost (a whole run has none: it
    /// reads everything): "aggregate: by key, median() needs every row of a group; per changed row, its key's rows read
    /// again".
    pub fn said(&self) -> String {
        let (rule, cost) = match self.rule {
            Rule::OnChange => ("row by row", Some("that row alone")),
            Rule::AddsUp => ("adds up", Some("one merge into its group's row")),
            Rule::Join => ("the join rule", Some("the other side's rows it matches")),
            Rule::ByKey => ("by key", Some("its key's rows read again")),
            Rule::Top => ("first rows", Some("a compare with its key's first rows")),
            Rule::Whole => ("run whole", None),
        };
        let what = match self.kind.as_str() {
            "scan" if self.reads => "scan of its source".to_string(),
            "scan" => "scan of another table".to_string(),
            k => k.to_string(),
        };
        let why = self.why.as_ref().map_or(String::new(), |w| format!(", {w}"));
        let cost = cost.map_or(String::new(), |c| format!("; per changed row, {c}"));
        format!("{what}: {rule}{why}{cost}")
    }
}

/// Node `n` (not its inputs) with its rule: its kind's entry (none: whole, named by its kind), an aggregate by its
/// functions (`ChangeRules::needs_every_row`).
fn ruled(n: &LogicalPlan, rules: &ChangeRules, of: &TableReference) -> Node {
    let kind = kind(n);
    let (rule, words) = rules.node(&kind).map_or((Rule::Whole, kind.clone()), |e| (e.rule, e.words.to_string()));
    let why = match n {
        LogicalPlan::Aggregate(a) => rules.needs_every_row(a),
        _ => None,
    };
    Node { rule: if why.is_some() { Rule::ByKey } else { rule }, why, words, reads: reads(n, of), inlined: inlined(n), kind }
}

/// What makes a view look across rows of its source `of` that each write's rows alone can't answer (`chosen` asks
/// this): reading it twice, or below the view's own GROUP BY if it has one (`views::top_aggregate`), the first node that reads it and
/// whose rule isn't row by row or the join's ("a window function over o looks across its rows").
pub fn across(rules: &ChangeRules, plan: &LogicalPlan, of: &TableReference) -> Option<String> {
    // (each read of `of` once: its scan, or the alias of its plan inlined with no scan of it under it, as a table read
    // through `query::named` is: a column renamed, dropped, moved or read as another type)
    let mut scans = 0;
    let _ = crate::optimize::steps_seen(plan, &mut |n| {
        scans += (crate::rerun::names(n, of) && !n.inputs().iter().any(|i| reads(i, of))) as usize;
        Ok(TreeNodeRecursion::Continue)
    });
    if scans > 1 {
        return Some(format!("it reads {of} twice"));
    }
    walk(rules, crate::views::top_aggregate(plan).map_or(plan, |a| a.inputs()[0]), of).into_iter().find(|n| n.reads && !matches!(n.rule, Rule::OnChange | Rule::Join)).map(|n| format!("{} over {of} looks across its rows", n.words))
}

/// Does `n` read table `of`: a scan of it or the alias of its plan inlined (`rerun::names`), `n` or under it,
/// subqueries included (`across`' test)?
fn reads(n: &LogicalPlan, of: &TableReference) -> bool {
    let mut found = false;
    let _ = crate::optimize::steps_seen(n, &mut |p| {
        found = crate::rerun::names(p, of);
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// A node's kind, as the section names it: an extension's node by its own name.
fn kind(n: &LogicalPlan) -> String {
    let k = match n {
        LogicalPlan::TableScan(_) => "scan",
        LogicalPlan::Projection(_) => "projection",
        LogicalPlan::Filter(_) => "filter",
        LogicalPlan::SubqueryAlias(_) => "alias",
        LogicalPlan::Union(_) => "union",
        LogicalPlan::Unnest(_) => "unnest",
        LogicalPlan::Values(_) => "values",
        LogicalPlan::EmptyRelation(_) => "empty",
        LogicalPlan::RecursiveQuery(_) => "recursive",
        LogicalPlan::Repartition(_) => "repartition",
        LogicalPlan::Join(j) if crate::asof::marked(j) => "as-of join",
        LogicalPlan::Join(j) => match j.join_type {
            JoinType::Inner => "inner join",
            JoinType::Left => "left join",
            JoinType::Right => "right join",
            JoinType::Full => "full join",
            JoinType::LeftSemi | JoinType::RightSemi | JoinType::LeftMark | JoinType::RightMark => "semi join",
            JoinType::LeftAnti | JoinType::RightAnti => "anti join",
        },
        LogicalPlan::Aggregate(_) => "aggregate",
        LogicalPlan::Distinct(Distinct::All(_)) => "distinct",
        LogicalPlan::Distinct(Distinct::On(_)) => "distinct on",
        LogicalPlan::Window(_) => "window",
        LogicalPlan::Sort(_) => "sort",
        LogicalPlan::Limit(_) => "limit",
        LogicalPlan::Subquery(_) => "subquery",
        LogicalPlan::Extension(e) => return e.node.name().to_string(),
        _ => "other", // (a statement's node, never in a view's query: DML, DDL, EXPLAIN, …)
    };
    k.to_string()
}

/// What `way` reads beside a view's plan: the table it follows, and what `views::made` reads of the lake around it
/// (`way` reads no lake).
pub struct Source {
    /// The table it follows (`views::followed` of the query's first table).
    pub name: String,
    /// Its table, as SQL names its columns (`TableMeta::logical`): keyed, partial rows, a last step, history.
    pub meta: TableMeta,
    /// The view that table is, if it is one.
    pub upstream: Option<View>,
    /// The view kept by key whose replaced rows reach it (`views::replaced`).
    pub replaced_by: Option<String>,
    /// Whether the tables it joins can be followed by key (`rerun::joins`), or why not, in its words.
    pub joins: Result<(), String>,
    /// Whether it moves at ticks (`SCHEDULE`, `AFTER`, a lag: `Moves::words`): a GROUP BY over joins is kept by key only
    /// then (J8 piece 2, Q6).
    pub ticks: bool,
    /// Why no write's rows say what its query gives next, if they don't: it reads a table's changes, or a table as it was
    /// (`views::reads_apart`).
    pub apart: Option<String>,
    /// Whether the tables it joins to a keyed source take each write's rows to it in the write's commit (`views::looks_up_of`, over
    /// joins that say which rows those change, `plain_joins`): then such a view is kept as one of a table with no key is.
    pub looked: bool,
    /// Why a table the view reads beside its source can't be followed, if one can't: a subquery over it, or a view or a table
    /// no write's rows are matched in (`views::unfollowed`). Asked last in `chosen`, so only a view that no other rule runs
    /// whole runs whole for it.
    pub unfollowed: Option<String>,
    /// What the view's table keeps as rows come (`views::finished`, then `views::merges`): the plan it keeps (its partial
    /// query's, when reads finish it) and how each aggregate column merges; or why it can't, as made words it (a reason
    /// takes the words to their first colon).
    pub kept: Result<(LogicalPlan, BTreeMap<String, String>), String>,
}

/// Which of made's checks picked a view's way (`Way::step`), so made refuses an option in that check's own words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Its source is worked out as it is read (a last step, history): made's first check, of its source.
    Source,
    /// Its source is a keyed table, whose changes it can't take back (made's first check too).
    Keyed,
    /// Its table can't keep its rows as they come (`Source::kept` is Err).
    Kept,
    /// A node looks across its source's rows, or it reads its source twice (`across`).
    Across,
    /// Its source is kept by key and it can't take the replaced rows back (`Source::replaced_by`).
    Replaced,
}

/// How a view is kept (`way`): its plan's nodes with their rules, and the view's.
#[derive(Debug)]
pub struct Way {
    /// Each node of the plan its table keeps (its partial query's, when reads finish it), top down, subqueries included; a
    /// first-rows view's ORDER BY and LIMIT, or ranking window, Top.
    pub nodes: Vec<Node>,
    /// The view's rule: OnChange or AddsUp (kept from each change, in its commit), ByKey or Whole (its query run again); never Top, which is its nodes'.
    pub view: Rule,
    /// Why it runs its query again, as `pondra.flows.reason` says it (`Rerun::reason`); None when kept from each change.
    pub reason: Option<String>,
    /// The check that picked it; None when kept from each change.
    pub step: Option<Step>,
    /// That check's own words, as made's refusals start: the source check's why, `Source::kept`'s error whole, `across`'
    /// what, the replaced branch's `again`. None when kept from each change.
    pub cause: Option<String>,
}

impl Way {
    /// As `pondra.flows.refresh` says it.
    #[cfg_attr(not(test), allow(dead_code))] // (the tests hold `way` to made's refresh word)
    pub fn refresh(&self) -> &'static str {
        match self.view {
            Rule::ByKey => "by key",
            Rule::Whole => "full",
            _ => "incremental",
        }
    }
}

/// A view's way, from a walk of its plan (`plan`, its query as `views::made` plans it) and what made reads of its source,
/// in made's order and words: a source worked out as it is read (a last step, history), or a keyed table read other than
/// row by row or by one GROUP BY of its rows alone: whole; rows its table can't keep
/// as they come (`Source::kept`): by key when an aggregate needs every row and the view can be, else whole; a node below
/// its own GROUP BY that reads the source and isn't row by row, or the source read twice: by key, first rows (`top.rs`)
/// or whole; a source kept by key whose replaced rows it can't take back: by key or whole; else kept from each change.
pub fn way(plan: &LogicalPlan, source: &Source) -> Way {
    way_in(crate::registry::get().section::<ChangeRules>(), plan, source)
}

/// Each node of a view's plan with its kind's rule (no way chosen, so no first rows: `topped`), as `how` says them: a view
/// kept from each change that moves at ticks (`SCHEDULE`, `AFTER`) runs by key or whole, whatever its way (`views::made`).
pub fn said(plan: &LogicalPlan, source: &str) -> Vec<String> {
    told(&walk(crate::registry::get().section::<ChangeRules>(), plan, &crate::query::table_ref(source)))
}

/// The lines that say each of `nodes` with its rule, but a table's own steps (`Node::inlined`).
pub fn told(nodes: &[Node]) -> Vec<String> { nodes.iter().filter(|n| !n.inlined).map(Node::said).collect() }

/// `way` by the rules in `rules` (the registry's, or a test's own: an extension's node with its entry or without).
pub fn way_in(rules: &ChangeRules, plan: &LogicalPlan, source: &Source) -> Way {
    let kept = source.kept.as_ref().map_or(plan, |(k, _)| k);
    let of = crate::query::table_ref(&source.name);
    let mut nodes = walk(rules, kept, &of);
    let (view, reason, step, cause) = chosen(rules, plan, kept, source, &mut nodes, &of);
    Way { nodes, view, reason, step, cause }
}

/// The nodes a view of first rows keeps from the change while rows are only added (`top.rs`): its ORDER BY and LIMIT, or
/// its ranking window, over its source (on a plan `Top::of` takes, the only sort, limit or window nodes that read it).
/// Their rule is Top, and their why `said` (`Top::said`).
fn topped(nodes: &mut [Node], said: String) {
    for n in nodes.iter_mut().filter(|n| n.reads && matches!(n.kind.as_str(), "sort" | "limit" | "window")) {
        (n.rule, n.why) = (Rule::Top, Some(said.clone()));
    }
}

/// What of a view kept from each change (`Rule::OnChange`, `Rule::AddsUp`) isn't kept from each write's rows alone, of
/// `kept` (the plan its table keeps, `Source::kept`) and the tables it looks up as writes arrive (`views::looks_up_of`,
/// worked out once `way` keeps it from each change): a table one join reads on both sides works the whole query out
/// again. Joined with "; "; None when nothing does. `Way::reason` stays the rerun's reason only.
#[cfg_attr(not(test), allow(dead_code))] // (G1f says it in EXPLAIN and pondra.flows)
pub(crate) fn note(kept: &LogicalPlan, looks_up: &[String]) -> Option<String> {
    let notes: Vec<String> = looks_up.iter().filter(|t| read_on_both_sides(kept, t)).map(|t| format!("{t} is read on both sides of a join, so a write to {t} works the whole query out again")).collect();
    (!notes.is_empty()).then(|| notes.join("; "))
}

/// Does a join of `plan` (not an as-of join) read `table` on both sides (`both_sides`)?
fn read_on_both_sides(plan: &LogicalPlan, table: &str) -> bool {
    let mut found = false;
    let _ = crate::optimize::own_steps_seen(plan, &mut |n| {
        if let LogicalPlan::Join(j) = n {
            if !crate::asof::marked(j) && both_sides(j, table) {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// What `rerun::create` takes by key: the plan has keys, none of them nor a filter made of a system column its change can't give, and the source is keyed by nothing, keeps no partial rows and is not finished or history,
/// and, a GROUP BY over joins, it moves at ticks (Q6).
pub(crate) fn fits_by_key(plan: &LogicalPlan, source: &Source) -> bool {
    let src = &source.meta;
    crate::rerun::keys(plan).is_ok() && !crate::rerun::picks_by_system_columns(plan) && src.key.is_empty() && src.merge.is_empty() && src.finish.is_none() && src.history.is_none() && source.upstream.as_ref().is_none_or(|u| u.sessions.is_none() || u.rerun.is_some()) && source.joins.is_ok() && (source.ticks || !crate::rerun::over_joins(plan))
}

/// `way`'s choice: the view's rule, why, the check that picked it and its words (made's checks, in made's order and words:
/// made asks it); a first-rows view's nodes it marks Top (`topped`).
fn chosen(rules: &ChangeRules, plan: &LogicalPlan, kept: &LogicalPlan, source: &Source, nodes: &mut [Node], of: &TableReference) -> (Rule, Option<String>, Option<Step>, Option<String>) {
    let name = source.name.as_str();
    let src = &source.meta;
    let whole = |why: String, step: Step, cause: String| (Rule::Whole, Some(format!("{why}: the whole query is run again")), Some(step), Some(cause));
    // (what can't be followed only by running its query again, and why)
    if let Some(what) = &source.apart {
        return whole(what.clone(), Step::Across, what.clone());
    }
    if src.finish.is_some() {
        let why = format!("{name} works its columns out as it is read (avg, HAVING, …), from partial rows a view can't follow");
        return whole(why.clone(), Step::Source, why);
    }
    if src.history.is_some() {
        let why = format!("{name} is a history view, whose __start_at and __end_at are worked out as it is read");
        return whole(why.clone(), Step::Source, why);
    }
    // (a row over its table's TTL goes without a write, and one put in its place finds no old row to take back: no view of the table,
    // nor one that joins it (`views::followable_tables`), is kept from its changes. The table's TTL can't come later either
    // (`views::given_a_ttl`))
    if src.ttl.is_some() && source.upstream.is_none() {
        let why = format!("{name} has a TTL: a row past it goes without a write, so no change says that a view loses it");
        return whole(why.clone(), Step::Keyed, why);
    }
    // (a keyed table's change hands its views the rows it replaces (`change::appends`): a view row by row or of one GROUP BY, of its
    // rows alone or of tables joined to them, takes them back as it does an append table's; any other view of it runs whole)
    if source.upstream.is_none() && matches!(crate::rerun::unfollow(src), Some(crate::rerun::Unfollow::Keyed)) && !source.looked && !crate::views::alone(kept, true) {
        let why = format!("{name} is keyed: a view of it takes back the rows its changes replace only row by row or as one GROUP BY, over it alone or over tables it joins");
        return whole(why.clone(), Step::Keyed, why);
    }
    // (what `rerun::create` takes by key: else the query runs whole)
    let fits = fits_by_key(plan, source);
    let merge = match &source.kept {
        Ok((_, merge)) => merge,
        // (what the rows alone can't keep: by key, if it can be; else run whole)
        Err(e) => {
            let need = nodes.iter().filter(|n| n.kind == "aggregate").find_map(|n| n.why.clone());
            return match (need, fits) {
                (Some(need), true) => (Rule::ByKey, Some(format!("{need}: the groups a change touches are worked out again")), Some(Step::Kept), Some(e.clone())),
                (Some(need), false) => whole(format!("{need}, and {}", match crate::rerun::keys(plan) {
                    _ if !src.key.is_empty() => format!("{name} is keyed (a new row says nothing of the group its key's old row was in)"),
                    _ if !src.merge.is_empty() || src.finish.is_some() => format!("{name} keeps partial rows"),
                    _ if src.history.is_some() => format!("{name} is a history view (its versions are worked out as it is read)"),
                    // (a GROUP BY over joins that moves with every commit: whole, in its words of before, Q6)
                    _ if !source.ticks && crate::rerun::over_joins(plan) => "it reads more than one table".to_string(),
                    Err(e) => format!("{e:#}"),
                    Ok(_) if crate::rerun::picks_by_system_columns(plan) => "a key or a filter reads a system column that a change doesn't give as the row had it".to_string(),
                    Ok(_) => match &source.joins {
                        Err(e) => e.clone(),
                        Ok(()) => format!("{name} cuts sessions as they close"),
                    },
                }), Step::Kept, e.clone()),
                (None, _) => whole(e.trim_start_matches("Error during planning: ").split(": ").next().unwrap_or_default().to_string(), Step::Kept, e.clone()),
            };
        }
    };
    // (a query that looks across its source's rows, which each write's rows alone can't answer)
    if let Some(what) = across(rules, kept, of) {
        // (windows within keys it selects: only the keys a change touches; `fits` holds only for them here)
        // (first rows, each key's or of all, and windows that go on: kept from the change while rows are only added, `goes_on.rs`)
        let adds = crate::goes_on::Adds::of(kept).filter(|_| crate::rerun::unfollow(src).is_none());
        // (through joins: of the tables whose new rows only add to the joined ones, while the others stay as they are)
        let added = |t: &crate::goes_on::Adds| match crate::top::grown(kept) {
            Some(tables) => format!("while rows are only added to {}, and to no other table it reads, {}", tables.join(" or "), t.said()),
            None => format!("while rows are only added, {}", t.said()),
        };
        return match crate::rerun::keys(kept) {
            Ok(keys) if fits => (Rule::ByKey, Some(match adds.filter(|t| t.by() == keys) {
                Some(t) => {
                    topped(nodes, t.said());
                    format!("{what}, each {}'s apart: the ones a delete or an update touches are worked out again; {}", keys.join(", "), added(&t))
                }
                None => format!("{what}, each {}'s apart: the ones a change touches are worked out again", keys.join(", ")),
            }), Some(Step::Across), Some(what)),
            _ => match adds.filter(|_| crate::top::grown(kept).is_none_or(|tables| !tables.is_empty())) {
                Some(t) => {
                    topped(nodes, t.said());
                    (Rule::Whole, Some(format!("{what}: the whole query is run again after a delete or an update; {}", added(&t))), Some(Step::Across), Some(what))
                }
                None => whole(what.clone(), Step::Across, what),
            },
        };
    }
    // (a row view keeps its rows by their source rows' ids (`views::by_source`): one an outer join pads for its source holds
    // none. A GROUP BY view's padded groups come and go as its source's rows do, which each write's rows alone don't say:
    // working its groups out again in each write's commit reads the source for them, which costs every small write more than
    // running the whole query after a few (F2, measured 12-09: a RIGHT JOIN view over 2 M rows, 10-row INSERTs 70 ms
    // against 2 ms, the view run whole current 1.1 s after 50 of them). Nor by key: a padded group's key isn't its source
    // rows')
    if let Some(words) = null_side(kept, name) {
        let what = format!("a {words} gives rows without one of {name}'s rows");
        return whole(what.clone(), Step::Across, what);
    }
    // (its rows are replaced as their groups are worked out again: what follows must take them back)
    if let Some(k) = &source.replaced_by {
        let again = again(name, k);
        let ids = crate::views::keeps_ids(kept, merge, source.upstream.as_ref(), src);
        let subtracts = !merge.is_empty() && crate::views::alone(kept, true) && merge.values().all(|f| ["sum", "count"].contains(&f.as_str()) || crate::finish::parts(f)) && merge.values().any(|f| f == "count");
        if !(ids || subtracts) {
            let why = format!("{again}, replacing its rows, and only a view row by row or of sums and counts takes them back");
            return match fits {
                true => (Rule::ByKey, Some(format!("{why}: the groups a change touches are worked out again")), Some(Step::Replaced), Some(again)),
                false => whole(why, Step::Replaced, again),
            };
        }
    }
    // (a function whose answer changes as time passes, where it decides which rows are in or what they count: what each
    // write's rows said when they came no longer holds; run whole, on a timer (`rerun::create`'s `Full::timed`))
    if let Some(f) = crate::rerun::deciding(kept) {
        let what = format!("{f}() answers otherwise as time passes");
        return whole(what.clone(), Step::Across, what);
    }
    // (a table it reads beside its source that no write's rows reach: a change of that table says nothing of the rows it
    // changes here, so the query runs whole; asked last, so every choice above stays as it was)
    if let Some(why) = &source.unfollowed {
        return whole(why.clone(), Step::Across, why.clone());
    }
    (if merge.is_empty() { Rule::OnChange } else { Rule::AddsUp }, None, None, None)
}

/// Why a view of `source` gets replaced rows: it runs its query again, or follows `by`, which does (`Source::replaced_by`).
pub fn again(source: &str, by: &str) -> String {
    if by == source { format!("{source} runs its query again") } else { format!("{source} follows {by}, which runs its query again") }
}

/// Is a view's plan one GROUP BY (under projections alone: no HAVING), or none (a row view, M18c), over joins, filters
/// and projections of its tables, with no subquery: then the rows a write adds or takes away are its written rows' through
/// the joins, an outer join's NULL-padded rows that come or go among them (`delta`, F2; `rerun::after_writes`). `rows_of`:
/// a row view kept by its source's row ids (M18c), whose outer joins never have its source on the side that comes out
/// NULL (M18d): each of its rows still holds exactly one source row.
pub(crate) fn plain_joins(plan: &LogicalPlan, rows_of: Option<&str>) -> bool {
    let mut top = plan;
    while matches!(top, LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_)) {
        if top.expressions().iter().any(holds_subquery) {
            return false;
        }
        top = top.inputs()[0];
    }
    let input = match top {
        LogicalPlan::Aggregate(a) => a.input.as_ref(),
        _ => top, // (a row view's: what an aggregate below would be is refused there)
    };
    let below = crate::optimize::any_own_step(input, &mut |p| !plain_join_node(p, rows_of));
    !top.expressions().iter().any(holds_subquery) && !below
}

/// A node a plain join's plan may hold (`plain_joins`; P3's `rerun::stacked` below its first join): a projection, filter,
/// alias or scan, an inner join, or an outer join (a row view's, `rows_of`, never with its source on the side that comes
/// out NULL), none of whose expressions holds a subquery.
pub(crate) fn plain_join_node(p: &LogicalPlan, rows_of: Option<&str>) -> bool {
    let node = match p {
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::TableScan(_) => true,
        // (an as-of join looks each row up as of its own time, as it arrives: never worked out again, `asof.rs`)
        LogicalPlan::Join(j) if crate::asof::marked(j) => false,
        LogicalPlan::Join(j) => match j.join_type {
            JoinType::Inner => true,
            // (an outer join: its NULL-padded rows come and go with the other side's matches, `delta`; a row view's
            // every row holds one source row, so never with its source on the side that comes out NULL)
            JoinType::Left | JoinType::Right | JoinType::Full => rows_of.is_none_or(|s| !nulls(j, s)),
            _ => false,
        },
        _ => false,
    };
    node && !p.expressions().iter().any(holds_subquery)
}

/// Does `e` hold a subquery (scalar, EXISTS or IN)? Yes when it can't be walked.
fn holds_subquery(e: &Expr) -> bool {
    crate::optimize::any_in(e, &mut |e| matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)))
}

/// The words of the first outer join of `plan` that gives rows without one of `table`'s (`table` on its side that comes
/// out with NULLs: a LEFT JOIN's right, a RIGHT JOIN's left, either of a FULL JOIN's), None when no join does (F2).
pub(crate) fn null_side(plan: &LogicalPlan, table: &str) -> Option<&'static str> {
    let rules = ChangeRules::get();
    let mut words = None;
    let _ = crate::optimize::own_steps_seen(plan, &mut |n| {
        if let LogicalPlan::Join(j) = n {
            if !crate::asof::marked(j) && nulls(j, table) {
                words = rules.node(&kind(n)).map(|e| e.words);
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    words
}

/// `table` read on both sides of join `j`: its written rows would meet only each other (`delta` gives None for it).
pub(crate) fn both_sides(j: &datafusion::logical_expr::Join, table: &str) -> bool {
    scans(&j.left, table) && scans(&j.right, table)
}

/// Is `table`'s side of join `j` the one that comes out with NULLs (`null_side`, `delta`): a LEFT JOIN's right, a RIGHT
/// JOIN's left, either side of a FULL JOIN.
fn nulls(j: &datafusion::logical_expr::Join, table: &str) -> bool {
    match j.join_type {
        JoinType::Left => scans(&j.right, table),
        JoinType::Right => scans(&j.left, table),
        JoinType::Full => scans(&j.left, table) || scans(&j.right, table),
        _ => false,
    }
}

/// Does an append to `table` reach a view's query (`plan`, as `plain_joins` takes it) only as its own rows through the
/// joins: a plain join (`plain_joins`), `table` read on one side of each join only (`both_sides`), and never on a side
/// that comes out NULL (`nulls`)? Then the rows the query gains are its query over the appended rows alone, and it loses
/// none: a GROUP BY view adds their partial rows, as it does its source's (`views::derive`).
pub(crate) fn appends_alone(plan: &LogicalPlan, table: &str) -> bool {
    let split = crate::optimize::any_own_step(plan, &mut |n| matches!(n, LogicalPlan::Join(j) if both_sides(j, table) || nulls(j, table)));
    plain_joins(plan, None) && !split && scans(plan, table)
}

/// Column `i` of `p`, by its place: DataFusion names and qualifies a join's mark column as it likes.
fn by_place(p: &LogicalPlan, i: usize) -> Expr {
    Expr::Column(Column::from(p.schema().qualified_field(i)))
}

/// `plan` with its scan of `written` (a write's rows, `rerun::after_writes`) reading `rows` instead: the table as it was,
/// or as it is. DataFusion inlines `rows`' plan where the scan was, as it does a view's (`LogicalPlanBuilder::scan`).
fn reading(plan: &LogicalPlan, written: &Arc<dyn TableProvider>, rows: &Arc<dyn TableProvider>) -> datafusion::common::Result<LogicalPlan> {
    use datafusion::common::tree_node::Transformed;
    use datafusion::datasource::{provider_as_source, source_as_provider};
    use datafusion::logical_expr::LogicalPlanBuilder;
    let mut swap = |p: LogicalPlan| -> datafusion::common::Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::TableScan(s) = &p {
            // (matched by the provider itself: another table's plan may scan a table of the same name)
            let is_written = source_as_provider(&s.source).is_ok_and(|q| std::ptr::addr_eq(Arc::as_ptr(&q), Arc::as_ptr(written)));
            if is_written {
                let scan = LogicalPlanBuilder::scan_with_filters_fetch(s.table_name.clone(), provider_as_source(rows.clone()), s.projection.clone(), s.filters.clone(), s.fetch)?.build()?;
                return Ok(Transformed::yes(scan));
            }
        }
        // (a node above a swapped scan may have another nullability: its schema is worked out again)
        Ok(Transformed::yes(p.recompute_schema()?))
    };
    Ok(crate::optimize::own_plans_up(plan.clone(), &mut swap)?.data)
}

/// The join rule for a write to `table` (`Rule::Join`): `plan`, the view's query with `table` read as its written rows
/// (`written`, as `rerun::after_writes` gives them), made to give every row of the query the write adds or takes away
/// (more, never fewer): an inner join's as it is; an outer join whose NULL side reads `table` keeps the written rows'
/// matches (that side's NULLs dropped: LEFT or RIGHT made inner, FULL made one-sided) and adds the other side's rows
/// whose matches there went from none to some or back, NULL-padded: they match a written row and none of that side as
/// it was or as it is (`was`, `is`: `table` as it was and as it is, which `reading` puts in the written rows' place). None
/// when `table` is read on both sides of a join (its written rows would meet only each other): the caller works every
/// group out (`rerun::after_writes`).
pub(crate) fn delta(plan: LogicalPlan, table: &str, written: &Arc<dyn TableProvider>, was: &Arc<dyn TableProvider>, is: &Arc<dyn TableProvider>) -> datafusion::common::Result<Option<LogicalPlan>> {
    if matches!(plan, LogicalPlan::TableScan(_)) || !scans(&plan, table) {
        return Ok(Some(plan)); // (`table`'s written rows, or a part the write doesn't reach)
    }
    match plan {
        LogicalPlan::Join(j) => join_delta(j, table, written, was, is),
        p @ (LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Aggregate(_)) => {
            let inputs = p.inputs();
            let &[input] = &inputs[..] else { return Ok(None) };
            let Some(input) = delta(input.clone(), table, written, was, is)? else { return Ok(None) };
            Ok(Some(p.with_new_exprs(p.expressions(), vec![input])?))
        }
        _ => Ok(None),
    }
}

/// `delta` for a join `j` that reads `table` on one side: that side's changed rows meet the other side `o` as the join
/// does, and the NULL-padded rows of `o` come and go with `table`'s matches (see `delta`).
fn join_delta(j: datafusion::logical_expr::Join, table: &str, written: &Arc<dyn TableProvider>, was: &Arc<dyn TableProvider>, is: &Arc<dyn TableProvider>) -> datafusion::common::Result<Option<LogicalPlan>> {
    use datafusion::logical_expr::{EmptyRelation, Filter, Projection, Union};
    if both_sides(&j, table) {
        return Ok(None);
    }
    let left = scans(&j.left, table);
    let (s, o) = if left { (j.left.clone(), j.right.clone()) } else { (j.right.clone(), j.left.clone()) };
    let Some(changed) = delta(s.as_ref().clone(), table, written, was, is)? else { return Ok(None) };
    let changed = Arc::new(changed);
    let nulled = nulls(&j, table);
    // (J built from `build` and probed with `probe` (`built`). `of_s`: `build` is `table`'s side, which stands where
    // J's right input was when `s` is J's right; otherwise `build` is `o`, J's right when `s` is its left)
    let join = |build: Arc<LogicalPlan>, probe: Arc<LogicalPlan>, of_s: bool, join_type: JoinType| built(&j, build, probe, of_s != left, join_type);
    let kept = match (j.join_type, nulled) {
        (t, false) => t,
        (JoinType::Full, true) => if left { JoinType::Left } else { JoinType::Right },
        _ => JoinType::Inner,
    };
    // (the written rows' matches, in J's order of columns: with `s` on J's right, the join is built the other way round
    // and reordered)
    let rows = match left {
        true => join(changed.clone(), o.clone(), true, kept)?,
        false => {
            let cols = j.schema.columns().into_iter().map(Expr::Column).collect();
            LogicalPlan::Projection(Projection::try_new(cols, Arc::new(join(changed.clone(), o.clone(), true, kept.swap())?))?)
        }
    };
    if !nulled {
        return Ok(Some(rows));
    }
    // (`o`'s rows that match a written row, `o` probed. A written row is a row of `s` as it was or as it is, so such a row
    // is unmatched in both never: the padded rows are those unmatched in one of the two)
    let touched = Arc::new(join(changed.clone(), o.clone(), true, JoinType::RightSemi)?);
    let n = touched.schema().fields().len();
    let unmatched = match touched.schema().has_column_with_unqualified_name("mark") {
        // (the mark's column is named `mark`, which a touched column of that name would clash with: two anti joins
        // stand in for the marks; their rows are disjoint, as above)
        true => LogicalPlan::Union(Union::try_new(vec![
            Arc::new(join(touched.clone(), Arc::new(reading(&s, written, was)?), false, JoinType::LeftAnti)?),
            Arc::new(join(touched.clone(), Arc::new(reading(&s, written, is)?), false, JoinType::LeftAnti)?),
        ])?),
        false => {
            // (touched's rows marked by `s` as it was, the mark kept as `__was`, then marked by `s` as it is: the rows
            // unmatched in one of the two are kept)
            let marked = join(touched.clone(), Arc::new(reading(&s, written, was)?), false, JoinType::LeftMark)?;
            let cols = (0..n).map(|i| by_place(&marked, i)).chain([by_place(&marked, n).alias("__was")]).collect();
            let with_was = LogicalPlan::Projection(Projection::try_new(cols, Arc::new(marked))?);
            let marked = join(Arc::new(with_was), Arc::new(reading(&s, written, is)?), false, JoinType::LeftMark)?;
            let pass = !(by_place(&marked, n).and(by_place(&marked, n + 1)));
            let kept_rows = LogicalPlan::Filter(Filter::try_new(pass, Arc::new(marked))?);
            let cols = (0..n).map(|i| by_place(&kept_rows, i)).collect();
            LogicalPlan::Projection(Projection::try_new(cols, Arc::new(kept_rows))?)
        }
    };
    // (the NULL-padded rows, in J's order of columns: `touched`'s side keeps its rows, the other side is NULL)
    let none = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema: changed.schema().clone() }));
    let unmatched = Arc::new(unmatched);
    let padded = match left {
        true => join(none, unmatched, true, JoinType::Right)?,
        false => join(unmatched, none, false, JoinType::Left)?,
    };
    // (a union names its columns by their names alone, `g` then `g_1`, and names them again as the optimizer prunes
    // columns: each input's columns named by place first, then each named as J names it)
    let placed = |p: LogicalPlan| -> datafusion::common::Result<Arc<LogicalPlan>> {
        let cols = p.schema().columns().into_iter().enumerate().map(|(i, c)| Expr::Column(c).alias(format!("__c{i}"))).collect();
        Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(cols, Arc::new(p))?)))
    };
    let all = Union::try_new(vec![placed(rows)?, placed(padded)?])?;
    let named = j.schema.iter().enumerate().map(|(i, (q, f))| Expr::Column(Column::new_unqualified(format!("__c{i}"))).alias_qualified(q.cloned(), f.name())).collect();
    Ok(Some(LogicalPlan::Projection(Projection::try_new(named, Arc::new(LogicalPlan::Union(all)))?)))
}

/// Join `j` (its `on` and filter) of `build` and `probe`: `build` its left input, which DataFusion hashes
/// (`rerun::kept_as_written`), so the small side is built. `from_right`: `build` stands where J's right input was, so
/// J's pairs swap. Its columns are the new inputs', in their order.
pub(crate) fn built(j: &datafusion::logical_expr::Join, build: Arc<LogicalPlan>, probe: Arc<LogicalPlan>, from_right: bool, join_type: JoinType) -> datafusion::common::Result<LogicalPlan> {
    let mut k = j.clone();
    if from_right {
        k.on = k.on.iter().map(|(l, r)| (r.clone(), l.clone())).collect();
    }
    (k.left, k.right, k.join_type) = (build, probe, join_type);
    LogicalPlan::Join(k).recompute_schema()
}

// ---------------------------------------------------------------- each run's pick (G1d)

/// What a run of a view kept by key reads, in rows, from the lake's records without reading a file (`rerun::sized`): what
/// commits since its last run wrote to the tables it follows and took out of them, and what those tables and the view's
/// own table hold now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Change {
    /// Rows written: the log's, and those of files committed.
    pub wrote: u64,
    /// Rows taken out: old versions (a changed table's `{t}$deleted`), and the rows of files taken out or deleted from.
    pub took: u64,
    /// Rows the tables hold: in their files (sealed ones too) and in the log past them, a changed table's old versions too.
    pub tables: u64,
    /// Rows the view's table holds, counted alike.
    pub view: u64,
    /// A row written may touch no key: a WHERE (or an unnest) under the view's keys, through which `rerun::touched` reads
    /// them, may leave it out, so the touched keys' rows needn't hold it (`rerun::cuts_keys`).
    pub cut: bool,
    /// Rows a GROUP BY over joins' steps read of the tables beside each one's change (J8 piece 2, `rerun::joined_reads`):
    /// those their files' bounds can't rule out, a keyed table's all. 0 for a view of one table.
    pub others: u64,
    /// Rows a GROUP BY over joins' work-out reads of its tables at the touched keys (`rerun::joined_reads`), counted alike.
    pub at_keys: u64,
}

impl Change {
    /// What a run from the change reads at least: the change (`rerun::touched`), then the touched keys' rows, among them
    /// each row written that is still there (at least `wrote - took`), unless a row written may touch no key (`cut`). A
    /// GROUP BY over joins reads besides what its steps read beside the change (`others`) and its work-out (`at_keys`).
    /// The sum saturates: a count past `u64` reads as the most there is, never as a small one.
    pub fn from_change(&self) -> u64 {
        let again = if self.cut { 0 } else { self.wrote.saturating_sub(self.took) };
        [self.took, self.others, self.at_keys, again].into_iter().fold(self.wrote, u64::saturating_add)
    }

    /// What a whole run reads at most: every row of the tables, and of the view (`rerun::old_rows`, every key).
    pub fn whole(&self) -> u64 { self.tables + self.view }
}

/// How a run of a view kept by key goes (`pick`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pick {
    /// From the change: the keys it touches worked out again (`rerun::Work::Keys`).
    Change,
    /// Whole: every key worked out again (`rerun::Work::Every`).
    Whole,
}

/// How a run of a view kept by key goes, by what it reads (`Change`), and why, as the run says it: from the change, or
/// whole when the change's reads pass three quarters of a whole run's (a change that is most of its tables), so no run
/// reads more than a whole one; a tie stays with the change. Three quarters, not all: a run from the change also reads the
/// old rows of the keys it touches, in its tables and in the view's, which the records can't count, and a change near a
/// whole run's touches most keys (the never-slower bench, 2026-12-13: a window view's 300,000 rows written into 200,000,
/// at least 0.86 of a whole run's rows, read 1.31 times its bytes). Whole is never slower than whole; a run from the
/// change gives up at most a quarter of it there. `rerun::to_run` asks it when the change keeps no first rows
/// (`rerun::added`: those read the change and the view's rows, never more than whole). No session, no read, as `way`.
pub fn pick(c: &Change) -> (Pick, String) {
    let (change, whole) = (c.from_change(), c.whole());
    let said = format!("{} rows written and {} taken out since its last run", c.wrote, c.took);
    match change.saturating_mul(4) > whole.saturating_mul(3) {
        true => (Pick::Whole, format!("{said}, most of what it reads: run whole (at most {whole} rows read; from the change, at least {change})")),
        false => (Pick::Change, format!("{said}: the keys they touch are worked out again (at least {change} rows read; whole, at most {whole})")),
    }
}

/// Whether a GROUP BY over joins reads its log's part of its change to weigh a run from it further (`rerun::by_steps`,
/// J8 P9), once its records' bound (no row read) sends it whole and `read` of its change's rows sit in its log: those are
/// read only where they are at most a fifth of a whole run's (P8: a read of the change alone was 147 ms of a 187 ms tick
/// whose whole run took 40; a change of 0.11-0.17 of whole still ran faster from its keys). A weighing that runs whole
/// holds the next ones off (`rerun::Timings::weighed`), and one whose rows, at the last such read's cost a row, would take
/// more than half the last whole run's time (a fifth after a weighing that ran whole; never under 10 ms) isn't read
/// either (`rerun::Timings::costly`). A tie stays with the change.
pub fn weighable(read: u64, c: &Change) -> (Pick, String) {
    let whole = c.whole();
    match read > whole / 5 {
        true => (Pick::Whole, format!("{} rows written and {} taken out since its last run: weighing its joins would read {read} rows of its log, more than a fifth of a whole run's ({whole}): run whole", c.wrote, c.took)),
        false => (Pick::Change, String::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ddl::Ddl;
    use crate::store::Lake;
    use crate::write::Stmt;
    use anyhow::{Context, Result};
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    use crate::registry::BuiltIn;

    /// `sql`'s plan as a view's query is planned, over `o` (id, g, c, amount, ts) and `m` (g, who), both empty.
    async fn planned(sql: &str) -> datafusion::common::Result<LogicalPlan> {
        let ctx = SessionContext::new();
        let o = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("g", DataType::Utf8, true), Field::new("c", DataType::Utf8, true), Field::new("amount", DataType::Int64, true), Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true)]));
        let m = Arc::new(Schema::new(vec![Field::new("g", DataType::Utf8, true), Field::new("who", DataType::Utf8, true)]));
        for (name, schema) in [("o", o), ("m", m)] {
            ctx.register_table(name, Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![RecordBatch::new_empty(schema)]])?))?;
        }
        Ok(ctx.sql(sql).await?.into_unoptimized_plan())
    }

    /// The registry's rules, as `way` reads them.
    fn rules() -> &'static ChangeRules {
        crate::registry::get().section::<ChangeRules>()
    }

    /// Each node's (kind, rule, reads) as `walk` gives them, top down.
    fn shape(plan: &LogicalPlan, of: &TableReference) -> Vec<(String, Rule, bool)> {
        walk(rules(), plan, of).into_iter().map(|n| (n.kind, n.rule, n.reads)).collect()
    }

    #[tokio::test]
    async fn each_node_takes_its_kinds_rule() -> datafusion::common::Result<()> {
        let of = crate::query::table_ref("o");
        let s = |k: &str, r: Rule, reads: bool| (k.to_string(), r, reads);

        let p = planned("SELECT g, median(amount) AS m FROM o WHERE amount > 0 GROUP BY g").await?;
        assert_eq!(shape(&p, &of), vec![s("projection", Rule::OnChange, true), s("aggregate", Rule::ByKey, true), s("filter", Rule::OnChange, true), s("scan", Rule::OnChange, true)]);
        let agg = walk(rules(), &p, &of).into_iter().find(|n| n.kind == "aggregate").unwrap();
        assert_eq!(agg.why.as_deref(), Some("median() needs every row of a group"));

        let p = planned("SELECT id, sum(amount) OVER (PARTITION BY g) AS s FROM o ORDER BY id").await?;
        assert_eq!(shape(&p, &of)[0], s("sort", Rule::Whole, true));
        assert!(shape(&p, &of).contains(&s("window", Rule::ByKey, true)));
        assert!(shape(&p, &of).contains(&s("scan", Rule::OnChange, true)));

        let p = planned("SELECT DISTINCT g FROM o").await?;
        assert_eq!(shape(&p, &of), vec![s("distinct", Rule::AddsUp, true), s("projection", Rule::OnChange, true), s("scan", Rule::OnChange, true)]);

        let p = planned("SELECT o.id, m.who FROM o JOIN m ON o.g = m.g").await?;
        assert_eq!(shape(&p, &of), vec![s("projection", Rule::OnChange, true), s("inner join", Rule::Join, true), s("scan", Rule::OnChange, true), s("scan", Rule::OnChange, false)]);

        let p = planned("SELECT id, g FROM o DISTRIBUTE BY g").await?;
        assert_eq!(shape(&p, &of), vec![s("repartition", Rule::OnChange, true), s("projection", Rule::OnChange, true), s("scan", Rule::OnChange, true)]);
        assert_eq!(across(rules(), &p, &of), None);
        assert_eq!(across(rules(), &planned("SELECT id, sum(amount) OVER (PARTITION BY g) AS s FROM o").await?, &of), Some("a window function over o looks across its rows".to_string())); // (with its ORDER BY, the sort above it is named first, as made's check always did)
        assert_eq!(across(rules(), &planned("SELECT id FROM o ORDER BY id LIMIT 3").await?, &of), Some("ORDER BY or LIMIT over o looks across its rows".to_string()));
        assert_eq!(across(rules(), &planned("SELECT id FROM o WHERE amount > (SELECT avg(amount) FROM o)").await?, &of), Some("it reads o twice".to_string()));
        assert_eq!(across(rules(), &planned("SELECT o.id, m.who FROM o JOIN m ON o.g = m.g").await?, &of), None);
        let p = planned("SELECT g FROM o UNION ALL SELECT g FROM m").await?; // (a view of a UNION ALL follows its left side's table, and `views::reads_apart` runs such a view whole: here the union's rule is pinned on the walk)
        assert!(shape(&p, &of).contains(&s("union", Rule::OnChange, true)), "{:?}", shape(&p, &of));
        assert!(shape(&p, &of).contains(&s("scan", Rule::OnChange, false)), "m's scan reads not o");
        assert_eq!(across(rules(), &p, &of), None);
        Ok(())
    }

    /// An append to a table a view's query only joins as its own rows (`appends_alone`): an inner join, a join with the
    /// table on the kept side only, and never a self join, a FULL JOIN or a subquery read.
    #[tokio::test]
    async fn an_append_to_a_joined_table_reaches_the_view_as_its_own_rows() -> datafusion::common::Result<()> {
        let sum = "SELECT o.c, count(*) AS n, sum(o.amount) AS s FROM o";
        let p = planned(&format!("{sum} JOIN m ON o.g = m.g GROUP BY o.c")).await?;
        assert!(appends_alone(&p, "m") && appends_alone(&p, "o"), "an inner join: either side");
        let p = planned(&format!("{sum} LEFT JOIN m ON o.g = m.g GROUP BY o.c")).await?;
        assert!(appends_alone(&p, "o") && !appends_alone(&p, "m"), "a LEFT JOIN: only the kept side");
        let p = planned(&format!("{sum} RIGHT JOIN m ON o.g = m.g GROUP BY o.c")).await?;
        assert!(appends_alone(&p, "m") && !appends_alone(&p, "o"), "a RIGHT JOIN: only the kept side");
        let p = planned(&format!("{sum} FULL JOIN m ON o.g = m.g GROUP BY o.c")).await?;
        assert!(!appends_alone(&p, "o") && !appends_alone(&p, "m"), "a FULL JOIN: neither");
        let p = planned("SELECT o.c, count(*) AS n FROM o JOIN o AS p ON o.id = p.id GROUP BY o.c").await?;
        assert!(!appends_alone(&p, "o"), "a self join: o on both sides");
        let p = planned("SELECT o.c, count(*) AS n FROM o WHERE o.g IN (SELECT g FROM m) GROUP BY o.c").await?;
        assert!(!appends_alone(&p, "m") && !appends_alone(&p, "o"), "m read in a subquery: not plain");
        Ok(())
    }

    /// One table (audit 12-09 L1): every name of every aggregate it keeps is split by `finish::split` (or kept as itself:
    /// count, sum, min and max), and a message lists each aggregate once, by its first name.
    #[test]
    fn every_kept_aggregate_is_split_or_kept_as_itself() {
        let all: std::collections::HashSet<String> = AGGREGATES.iter().flat_map(|a| a.names.iter().map(|n| n.to_string())).collect();
        for a in AGGREGATES.iter().filter(|a| a.kept != Partial::State) {
            for name in a.names {
                let of = if *name == "approx_percentile_cont" { "x, 0.5" } else { "x" }; // (a percentile says which)
                for parts in [true, false] {
                    let split = crate::finish::split(&format!("SELECT k, {name}({of}) AS v FROM t GROUP BY k"), &["k".into(), "v".into()], &all, parts, &|_| None).expect("a split");
                    assert_eq!(split.is_none(), matches!(a.kept, Partial::Merged(_)), "{name}");
                }
            }
        }
        let rules = ChangeRules::get();
        assert_eq!(rules.kept(), "count, sum, avg, min, max, stddev, stddev_pop, variance, var_pop, bool_and, bool_or, approx_distinct, hll_accumulate, hll_combine, approx_percentile_cont, approx_percentile_accumulate and approx_percentile_combine");
        assert_eq!(rules.totals(), "count, sum, avg, min, max, bool_and and bool_or");
        assert!(rules.aggregate("var_samp").is_some() && rules.aggregate("median").is_none());
    }

    #[test]
    fn an_extensions_aggregate_is_refused() {
        let mut rules = ChangeRules::default();
        rules.add_aggregate(&AggregateRule { names: &["x"], kept: Partial::Merged("sum"), extension: "ext" });
        let err = rules.check(&Registry::build(&[])).unwrap_err();
        assert!(err.starts_with("x() from ext: a view's table can't merge an extension's aggregate yet"), "{err}");
    }

    #[test]
    #[should_panic(expected = "the registry's change rules section: filter has two rules (engine and twice)")]
    fn two_rules_for_one_kind_are_refused() {
        let engine = BuiltIn { name: "engine", requires: &[], register };
        let twice = BuiltIn { name: "twice", requires: &[], register: |r| r.section_mut::<ChangeRules>().add_node(&NodeRule { kind: "filter", rule: Rule::Whole, words: "WHERE", extension: "twice" }) };
        Registry::build(&[&engine, &twice]);
    }

    /// A test extension's node over its input's rows (what it does with them is its own): `kind` names it "Doubled".
    #[derive(Debug, Hash, PartialEq, Eq, PartialOrd)]
    struct Doubled {
        input: LogicalPlan,
    }

    impl datafusion::logical_expr::UserDefinedLogicalNodeCore for Doubled {
        fn name(&self) -> &str {
            "Doubled"
        }
        fn inputs(&self) -> Vec<&LogicalPlan> {
            vec![&self.input]
        }
        fn schema(&self) -> &datafusion::common::DFSchemaRef {
            self.input.schema()
        }
        fn expressions(&self) -> Vec<Expr> {
            vec![]
        }
        fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "Doubled")
        }
        fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> datafusion::common::Result<Self> {
            Ok(Doubled { input: inputs.swap_remove(0) })
        }
    }

    /// An extension's node brings its rule: with no entry it is run whole, named by its kind; with its entry (row by row)
    /// its view is kept from each change. `views::alone` and `rerun::keys` don't read the table yet: such a view keeps no
    /// row ids and a delete or an update of its source is refused (`views::unfollowable`) until they do.
    #[tokio::test]
    async fn an_extensions_node_brings_its_rule() -> datafusion::common::Result<()> {
        let engine = BuiltIn { name: "engine", requires: &[], register };
        let doubling = BuiltIn { name: "doubling", requires: &["engine"], register: |r| r.section_mut::<ChangeRules>().add_node(&NodeRule { kind: "Doubled", rule: Rule::OnChange, words: "doubled rows", extension: "doubling" }) };
        let (bare, with) = (Registry::build(&[&engine]), Registry::build(&[&engine, &doubling]));
        let plan = LogicalPlan::Extension(datafusion::logical_expr::Extension { node: Arc::new(Doubled { input: planned("SELECT id, g FROM o").await? }) });
        let source = Source { name: "o".into(), meta: TableMeta::default(), upstream: None, replaced_by: None, joins: Ok(()), ticks: false, apart: None, looked: false, unfollowed: None, kept: Ok((plan.clone(), BTreeMap::new())) };

        let way = way_in(bare.section::<ChangeRules>(), &plan, &source);
        assert_eq!((way.refresh(), way.reason.as_deref()), ("full", Some("Doubled over o looks across its rows: the whole query is run again")));
        assert_eq!((way.nodes[0].kind.as_str(), way.nodes[0].rule, way.nodes[0].words.as_str()), ("Doubled", Rule::Whole, "Doubled"));

        let way = way_in(with.section::<ChangeRules>(), &plan, &source);
        assert_eq!((way.refresh(), way.reason.as_deref()), ("incremental", None));
        assert_eq!((way.nodes[0].kind.as_str(), way.nodes[0].rule, way.nodes[0].words.as_str()), ("Doubled", Rule::OnChange, "doubled rows"));
        assert!(!crate::views::alone(&plan, false) && crate::rerun::keys(&plan).is_err(), "views::alone and rerun::keys don't read the table yet");
        Ok(())
    }

    /// What `views::made` reads before it decides, for a view's query as its CREATE carries it: the plan and the
    /// `Source`, read as made reads them (the test's own reading: a change to made's reads that `way` doesn't follow
    /// shows here), and the tables it would look up, kept from each change (`note`'s) (every view as one that moves with every commit: `ticks` false).
    async fn seen(lake: &Lake, sql: &str) -> Result<(LogicalPlan, Source, Vec<String>)> {
        let node = crate::auth::Principal::node();
        let scope = &node.scope;
        let sql = crate::views::written_in(lake, sql, scope).await?;
        let name = crate::views::followed(lake, &crate::query::first_table(&sql)?).await?;
        let meta = lake.cat.get::<TableMeta>(&crate::store::table_key(&name)).await?.with_context(|| format!("no table {name}"))?.logical();
        let upstream = lake.cat.get::<View>(&crate::views::view_key(&name)).await?;
        let partial = upstream.is_some() && !meta.merge.is_empty();
        let replaced_by = crate::views::replaced(lake, &name).await?;
        let planned = crate::sys::planned(&sql)?;
        let ctx = crate::query::session_for(lake, &planned, "", None, scope).await?;
        let plan = crate::engine::sql(&ctx, &planned).await?.logical_plan().clone();
        let joins = crate::rerun::joins(lake, &plan, &sql, &name, scope).await.map(|_| ()).map_err(|e| format!("{e:#}"));
        let kept = async {
            let (kept, planned) = match crate::views::finished(lake, &ctx, &sql, &plan, scope).await? {
                Some(_) if partial => anyhow::bail!("{name} is a GROUP BY view, whose table keeps partial rows"), // (made's words, to their first colon)
                Some((partial_sql, partial_plan, _, _)) => (partial_plan, crate::sys::planned(&partial_sql)?.to_string()),
                None => (plan.clone(), planned.to_string()),
            };
            let (_, merge) = crate::views::merges(&kept, partial.then_some((name.as_str(), &meta)))?;
            Ok::<_, anyhow::Error>((kept, planned, merge))
        }.await.map_err(|e| e.to_string());
        // (made's own `can` and `checks`: the test shapes carry no options, so only what the lake says stops one)
        let can = !partial && meta.finish.is_none() && meta.history.is_none() && replaced_by.is_none() && upstream.as_ref().is_none_or(|u| u.ids);
        let mut source = Source { name, meta, upstream, replaced_by, joins, ticks: false, apart: None, looked: false, unfollowed: None, kept: kept.as_ref().map(|(k, _, m)| (k.clone(), m.clone())).map_err(Clone::clone) };
        if let (Ok((k, planned, merge)), None) = (&kept, &source.upstream) {
            source.looked = crate::views::looked(lake, None, &sql, planned, &source.name, &source.meta, k, merge, can, false, scope).await?;
        }
        // (made fills `unfollowed` the same way, for a view that `way` keeps from each change: its plain shape, no schedule)
        if way(&plan, &source).step.is_none() {
            if let Ok((_, planned, merge)) = &kept {
                source.unfollowed = crate::views::unfollowed(lake, None, &sql, planned, &source.name, merge, can, false, scope, &plan).await?;
            }
        }
        // (made reads what it looks up only once `way` keeps the view from each change: a view run again, a keyed one's
        // wrapped query among them, may read what no plan of its tables holds)
        let changes = matches!(way(&plan, &source).view, Rule::OnChange | Rule::AddsUp | Rule::Join);
        let looks_up = match &kept {
            Ok((_, planned, merge)) => crate::views::looks_up_of(lake, None, &sql, planned, &source.name, merge, can && changes, false, scope).await?.1,
            Err(_) => vec![],
        };
        Ok((plan, source, looks_up))
    }

    /// `way` picks what `views::made` picks, for each shape of the Nexmark and random_views.py queries, the harness's
    /// flows, and each branch of made's tree, and the joins and keyed views G1a-2 adds: made's own record (the refresh and reason it gives the view) is pinned, and
    /// the walk's choice is held to it; each step's own words are pinned on one shape.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn way_matches_todays_choice() -> Result<()> {
        let lake = Lake::open(&format!("memory://rules-of-change-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let tables = [
            ("bid", r#"{"columns": [["auction", "Int64"], ["bidder", "Int64"], ["price", "Int64"], ["channel", "Utf8"], ["url", "Utf8"], ["extra", "Utf8"], ["date_time", "Timestamp(Microsecond, None)"]]}"#),
            ("o", r#"{"columns": [["id", "Int64"], ["g", "Utf8"], ["c", "Utf8"], ["amount", "Int64"], ["ts", "Timestamp(Microsecond, None)"]]}"#),
            ("m", r#"{"columns": [["g", "Utf8"], ["who", "Utf8"]]}"#),
            ("orders", r#"{"columns": [["id", "Int64"], ["region", "Utf8"], ["buyer", "Utf8"], ["amount", "Int64"], ["status", "Utf8"]]}"#),
            ("ro", r#"{"columns": [["id", "Int64"], ["region", "Utf8"], ["amount", "Int64"]]}"#),
            ("customer_changes", r#"{"columns": [["id", "Int64"], ["name", "Utf8"], ["city", "Utf8"], ["op", "Utf8"], ["at", "Int64"]]}"#),
            ("k", r#"{"columns": [["id", "Int64"], ["g", "Utf8"], ["v", "Int64"]], "key": ["id"]}"#),
            ("person", r#"{"columns": [["id", "Int64"], ["name", "Utf8"], ["email_address", "Utf8"], ["credit_card", "Utf8"], ["city", "Utf8"], ["state", "Utf8"], ["extra", "Utf8"], ["date_time", "Timestamp(Microsecond, None)"]]}"#),
            ("auction", r#"{"columns": [["id", "Int64"], ["item_name", "Utf8"], ["description", "Utf8"], ["initial_bid", "Int64"], ["reserve", "Int64"], ["expires", "Timestamp(Microsecond, None)"], ["seller", "Int64"], ["category", "Int64"], ["extra", "Utf8"], ["date_time", "Timestamp(Microsecond, None)"]]}"#),
            ("side_input", r#"{"columns": [["id", "Int64"], ["label", "Utf8"]]}"#), // (tools/bench/nexmark.py's columns)
        ];
        for (name, spec) in tables {
            crate::write::create_table(&lake, name, spec).await?;
        }
        for setup in ["ALTER TABLE ro RENAME COLUMN amount TO total", "CREATE MATERIALIZED VIEW customers_history (PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at, delete_when = 'op = ''D''') AS SELECT id, name, city, op, at FROM customer_changes", "CREATE MATERIALIZED VIEW q5_counts AS SELECT window_start AS w, auction, count(*) AS num FROM bid GROUP BY auction, HOP(date_time, INTERVAL '2 seconds', INTERVAL '10 seconds') EMIT FINAL"] {
            let Some(Stmt::Ddl(ds)) = crate::write::parse(setup) else { panic!("{setup}") };
            crate::ddl::apply(&lake, ds.into_iter().next().unwrap(), &crate::auth::Principal::node()).await?;
        }

        // (name, query, made's refresh, made's reason: `None` when kept from each change)
        let w = |why: &str| Some(format!("{why}: the whole query is run again"));
        let k = |why: &str| Some(why.to_string());
        let shapes: Vec<(&str, &str, &str, Option<String>)> = vec![
            // Nexmark (tools/bench/nexmark.py's `pondra` queries)
            ("q0", "SELECT auction, bidder, price, date_time, extra FROM bid", "incremental", None),
            ("q1", "SELECT auction, bidder, 0.908 * price AS price, date_time, extra FROM bid", "incremental", None),
            ("q2", "SELECT auction, price FROM bid WHERE auction % 123 = 0", "incremental", None),
            ("q14", "SELECT auction, bidder, 0.908 * price AS price, CASE WHEN extract(hour FROM date_time) >= 8 AND extract(hour FROM date_time) <= 18 THEN 'dayTime' WHEN extract(hour FROM date_time) <= 6 OR extract(hour FROM date_time) >= 20 THEN 'nightTime' ELSE 'otherTime' END AS bid_time_type, date_time, extra, char_length(extra) - char_length(replace(extra, 'c', '')) AS c_counts FROM bid WHERE 0.908 * price > 1000000 AND 0.908 * price < 50000000", "incremental", None),
            ("q15", "SELECT CAST(date_time AS DATE) AS bid_day, count(*) AS total_bids, count(*) FILTER (WHERE price < 10000) AS rank1_bids, count(*) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_bids, count(*) FILTER (WHERE price >= 1000000) AS rank3_bids, count(DISTINCT bidder) AS total_bidders, count(DISTINCT bidder) FILTER (WHERE price < 10000) AS rank1_bidders, count(DISTINCT bidder) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_bidders, count(DISTINCT bidder) FILTER (WHERE price >= 1000000) AS rank3_bidders, count(DISTINCT auction) AS total_auctions, count(DISTINCT auction) FILTER (WHERE price < 10000) AS rank1_auctions, count(DISTINCT auction) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_auctions, count(DISTINCT auction) FILTER (WHERE price >= 1000000) AS rank3_auctions FROM bid GROUP BY 1", "by key", k("count(DISTINCT …) needs every row of a group: the groups a change touches are worked out again")),
            ("q16", "SELECT channel, CAST(date_time AS DATE) AS bid_day, max(to_char(date_time, '%H:%M')) AS bid_minute, count(*) AS total_bids, count(*) FILTER (WHERE price < 10000) AS rank1_bids, count(*) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_bids, count(*) FILTER (WHERE price >= 1000000) AS rank3_bids, count(DISTINCT bidder) AS total_bidders, count(DISTINCT bidder) FILTER (WHERE price < 10000) AS rank1_bidders, count(DISTINCT bidder) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_bidders, count(DISTINCT bidder) FILTER (WHERE price >= 1000000) AS rank3_bidders, count(DISTINCT auction) AS total_auctions, count(DISTINCT auction) FILTER (WHERE price < 10000) AS rank1_auctions, count(DISTINCT auction) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_auctions, count(DISTINCT auction) FILTER (WHERE price >= 1000000) AS rank3_auctions FROM bid GROUP BY 1, 2", "by key", k("count(DISTINCT …) needs every row of a group: the groups a change touches are worked out again")),
            ("q17", "SELECT auction, CAST(date_time AS DATE) AS bid_day, count(*) AS total_bids, count(*) FILTER (WHERE price < 10000) AS rank1_bids, count(*) FILTER (WHERE price >= 10000 AND price < 1000000) AS rank2_bids, count(*) FILTER (WHERE price >= 1000000) AS rank3_bids, min(price) AS min_price, max(price) AS max_price, avg(price) AS avg_price, sum(price) AS sum_price FROM bid GROUP BY 1, 2", "incremental", None),
            ("q18", "SELECT auction, bidder, price, channel, url, date_time, extra FROM (SELECT *, row_number() OVER (PARTITION BY bidder, auction ORDER BY date_time DESC) AS rank_number FROM bid) WHERE rank_number <= 1", "by key", k("a window function over bid looks across its rows, each bidder, auction's apart: the ones a delete or an update touches are worked out again; while rows are only added, each key's first row is kept from the change (an added row goes in only ahead of its key's first)")),
            ("q19", "SELECT * FROM (SELECT auction, bidder, price, channel, url, date_time, extra, row_number() OVER (PARTITION BY auction ORDER BY price DESC) AS rank_number FROM bid) WHERE rank_number <= 10", "by key", k("a window function over bid looks across its rows, each auction's apart: the ones a delete or an update touches are worked out again; while rows are only added, each key's first 10 rows are kept from the change (an added row goes in only ahead of its key's 10th)")),
            ("q21", "SELECT auction, bidder, price, channel, CASE WHEN lower(channel) = 'apple' THEN '0' WHEN lower(channel) = 'google' THEN '1' WHEN lower(channel) = 'facebook' THEN '2' WHEN lower(channel) = 'baidu' THEN '3' ELSE regexp_match(url, '(&|^)channel_id=([^&]*)')[2] END AS channel_id FROM bid WHERE regexp_match(url, '(&|^)channel_id=([^&]*)')[2] IS NOT NULL OR lower(channel) IN ('apple', 'google', 'facebook', 'baidu')", "incremental", None),
            ("q22", "SELECT auction, bidder, price, channel, split_part(url, '/', 4) AS dir1, split_part(url, '/', 5) AS dir2, split_part(url, '/', 6) AS dir3 FROM bid", "incremental", None),
            // random_views.py's SHAPES over o alone
            ("rv_rows", "SELECT id, g, amount FROM o WHERE amount > 50", "incremental", None),
            ("rv_distinct", "SELECT DISTINCT g, c FROM o WHERE amount > 50", "incremental", None),
            ("rv_sums", "SELECT g, count(*) AS n, sum(amount) AS s FROM o WHERE c <> 'a' GROUP BY g", "incremental", None),
            ("rv_counts", "SELECT g, c, count(*) AS n, count(amount) AS na, sum(amount) AS s FROM o GROUP BY g, c", "incremental", None),
            ("rv_minmax", "SELECT g, max(amount) AS hi, min(amount) AS lo, sum(amount) AS s FROM o GROUP BY g", "incremental", None),
            ("rv_last", "SELECT g, c, sum(amount) AS s, max(ts) AS last FROM o WHERE amount > 50 GROUP BY g, c", "incremental", None),
            ("rv_distinct_count", "SELECT g, max(amount) AS hi, min(amount) AS lo, count(DISTINCT c) AS cs FROM o GROUP BY g", "by key", k("count(DISTINCT …) needs every row of a group: the groups a change touches are worked out again")),
            ("med_o", "SELECT g, median(amount) AS med, count(*) AS n FROM o WHERE amount IS NOT NULL GROUP BY g", "by key", k("median() needs every row of a group: the groups a change touches are worked out again")),
            ("rv_newest_row", "SELECT g, c, amount, ts FROM (SELECT *, row_number() OVER (PARTITION BY g, c ORDER BY ts DESC, id DESC) AS rn FROM o) WHERE rn <= 1", "by key", k("a window function over o looks across its rows, each g, c's apart: the ones a change touches are worked out again")),
            // harness.py's flows()
            ("silver", "SELECT id, region, buyer, amount, amount * 2 AS doubled FROM orders WHERE status <> 'test'", "incremental", None),
            ("gold", "SELECT region, buyer, count(*) AS n, sum(amount) AS total FROM silver GROUP BY region, buyer", "incremental", None),
            ("big", "SELECT id, buyer, doubled FROM silver WHERE doubled > 1000", "incremental", None),
            ("platinum", "SELECT region, sum(n) AS n, sum(total) AS total FROM gold GROUP BY region", "incremental", None),
            ("gold_again", "SELECT region, buyer, sum(n) AS n, sum(total) AS total FROM gold GROUP BY region, buyer", "incremental", None),
            ("strict", "SELECT id, amount FROM orders", "incremental", None),
            ("rich", "SELECT * FROM gold WHERE total > 100", "full", w("gold is a GROUP BY view")),
            ("buyers", "SELECT region, count(*) AS n FROM gold GROUP BY region", "full", w("gold is a GROUP BY view")),
            ("above5", "SELECT region, sum(total) AS t FROM gold WHERE total > 5 GROUP BY region", "full", w("gold is a GROUP BY view")),
            ("by_total", "SELECT region, buyer, total, sum(n) AS n FROM gold GROUP BY region, buyer, total", "full", w("gold is a GROUP BY view")),
            ("h2", "SELECT id, city FROM customers_history WHERE __end_at IS NULL", "full", w("customers_history is a history view, whose __start_at and __end_at are worked out as it is read")),
            ("stamped", "SELECT id, now() AS seen FROM o", "incremental", None),
            ("recent_rows", "SELECT id, amount FROM o WHERE ts > now() - INTERVAL '1 day'", "full", w("now() answers otherwise as time passes")),
            ("recent_counts", "SELECT g, count(*) AS n FROM o WHERE ts > now() - INTERVAL '1 day' GROUP BY g", "full", w("now() answers otherwise as time passes")),
            ("recent_flags", "SELECT g, sum(CASE WHEN ts > now() - INTERVAL '1 day' THEN 1 ELSE 0 END) AS n FROM o GROUP BY g", "full", w("now() answers otherwise as time passes")),
            // (12-10 audit L2: a projection it gives its rows through only stamps them; one below a filter or a GROUP BY decides)
            ("stamped_below", "SELECT id, seen FROM (SELECT id, now() AS seen FROM o) s", "incremental", None),
            ("fresh_below", "SELECT id FROM (SELECT id, ts > now() - INTERVAL '1 day' AS fresh FROM o) s WHERE fresh", "full", w("now() answers otherwise as time passes")),
            ("fresh_groups", "SELECT fresh, count(*) AS n FROM (SELECT ts > now() - INTERVAL '1 day' AS fresh FROM o) s GROUP BY fresh", "full", w("now() answers otherwise as time passes")),
            // each other branch of made's tree
            ("ranked", "SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 2", "full", k("ORDER BY or LIMIT over orders looks across its rows: the whole query is run again after a delete or an update; while rows are only added, the first 2 rows are kept from the change (an added row goes in only ahead of the 2nd)")),
            ("counted", "SELECT count(*) AS n FROM orders", "full", w("an aggregating view needs GROUP BY columns in its SELECT")),
            ("running_total", "SELECT id, amount, sum(amount) OVER (ORDER BY id) AS running FROM o", "full", k("a window function over o looks across its rows: the whole query is run again after a delete or an update; while rows are only added, its new rows go on from its last one (one that comes late, before a row it has, runs it whole)")),
            ("ordered", "SELECT id, amount FROM o ORDER BY id", "full", w("ORDER BY or LIMIT over o looks across its rows")),
            // (a table with a renamed column is read through `query::named`'s view: its source seen all the same)
            ("ranked_renamed", "SELECT id, total FROM ro ORDER BY total DESC LIMIT 2", "full", k("ORDER BY or LIMIT over ro looks across its rows: the whole query is run again after a delete or an update; while rows are only added, the first 2 rows are kept from the change (an added row goes in only ahead of the 2nd)")),
            ("running_renamed", "SELECT id, total, sum(total) OVER (ORDER BY id) AS running FROM ro", "full", k("a window function over ro looks across its rows: the whole query is run again after a delete or an update; while rows are only added, its new rows go on from its last one (one that comes late, before a row it has, runs it whole)")),
            ("sizes", "SELECT n, count(*) AS groups FROM (SELECT g, count(*) AS n FROM o GROUP BY g) AS s GROUP BY n", "full", w("a GROUP BY under it over o looks across its rows")),
            ("above_avg", "SELECT id, amount FROM o WHERE amount > (SELECT avg(amount) FROM o)", "full", w("it reads o twice")),
            // (a subquery over another table: a change of m says nothing of the rows it changes here, so it runs whole, V1)
            ("in_m", "SELECT id, amount FROM o WHERE g IN (SELECT g FROM m)", "full", w("m is read in a subquery, or is a view, a table with a TTL or one no write's rows can be matched in, so a change of it says nothing of the rows it changes here")),
            ("top_groups", "SELECT g, count(*) AS n FROM o GROUP BY g HAVING count(*) > 2 ORDER BY n DESC LIMIT 3", "incremental", None),
            ("recent_med", "SELECT g, median(amount) AS med FROM o WHERE ts > now() - INTERVAL '1 day' GROUP BY g", "full", w("median() needs every row of a group, and now() answers otherwise as time passes")),
            ("keyed_med", "SELECT g, median(v) AS med FROM k GROUP BY g", "full", w("median() needs every row of a group, and k is keyed (a new row says nothing of the group its key's old row was in)")),
            // (a keyed table's changes hand its views the rows they replace: taken back row by row or by one GROUP BY alone)
            ("keyed_sum", "SELECT g, sum(v) AS s, count(*) AS n FROM k GROUP BY g", "incremental", None),
            ("keyed_rows", "SELECT id, v FROM k WHERE v > 0", "incremental", None),
            ("keyed_run", "SELECT id, v, sum(v) OVER (ORDER BY id) AS run FROM k", "full", w("k is keyed: a view of it takes back the rows its changes replace only row by row or as one GROUP BY, over it alone or over tables it joins")),
            // (and joined to other tables, as an append table's are; but where a write's rows don't say which rows of it change)
            ("keyed_join", "SELECT k.id, k.v, m.who FROM k JOIN m ON k.g = m.g", "incremental", None),
            ("keyed_join_sums", "SELECT m.who, sum(k.v) AS s, max(k.v) AS hi FROM k JOIN m ON k.g = m.g GROUP BY m.who", "incremental", None),
            ("keyed_left", "SELECT k.id, m.who FROM k LEFT JOIN m ON k.g = m.g", "incremental", None),
            ("keyed_right", "SELECT k.id, m.who FROM k RIGHT JOIN m ON k.g = m.g", "full", w("k is keyed: a view of it takes back the rows its changes replace only row by row or as one GROUP BY, over it alone or over tables it joins")),
            ("keyed_exists", "SELECT id, v FROM k WHERE EXISTS (SELECT 1 FROM m WHERE m.g = k.g)", "full", w("k is keyed: a view of it takes back the rows its changes replace only row by row or as one GROUP BY, over it alone or over tables it joins")),
            ("med_rows", "SELECT g, med FROM med_o WHERE med > 5", "incremental", None),
            ("med_top", "SELECT g, max(med) AS top FROM med_o GROUP BY g", "by key", k("med_o runs its query again, replacing its rows, and only a view row by row or of sums and counts takes them back: the groups a change touches are worked out again")),
            ("med_sums", "SELECT g, count(*) AS n, sum(med) AS s FROM med_o GROUP BY g", "incremental", None),
            ("distributed", "SELECT id, g FROM o DISTRIBUTE BY g", "incremental", None),
            ("rec_const", "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT o.id, r.n FROM o JOIN r ON o.amount = r.n", "incremental", None),
            ("rec_twice", "WITH RECURSIVE r AS (SELECT id AS n FROM o UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT o.id FROM o JOIN r ON o.id = r.n", "full", w("it reads o twice")),
            // Nexmark's joins (tools/bench/nexmark.py's `pondra` queries; q5 over q5_counts, made above)
            ("q4", "SELECT q.category, avg(q.final) AS avg_final FROM (SELECT max(b.price) AS final, a.category FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires GROUP BY a.id, a.category) q GROUP BY q.category", "full", w("a GROUP BY under it over auction looks across its rows")),
            ("q5", "SELECT c.w, c.auction, c.num FROM q5_counts c JOIN (SELECT w, max(num) AS maxn FROM q5_counts GROUP BY w) m ON c.w = m.w AND c.num >= m.maxn", "full", w("it reads q5_counts twice")),
            ("q8", "SELECT p.id, p.name, p.w AS starttime FROM (SELECT id, name, date_bin(INTERVAL '10 seconds', date_time) AS w FROM person GROUP BY 1, 2, 3) p JOIN (SELECT seller, date_bin(INTERVAL '10 seconds', date_time) AS w FROM auction GROUP BY 1, 2) a ON p.id = a.seller AND p.w = a.w", "full", w("a GROUP BY under it over person looks across its rows")),
            ("q9", "SELECT id, item_name, seller, category, auction, bidder, price, bid_date_time FROM (SELECT a.id, a.item_name, a.seller, a.category, b.auction, b.bidder, b.price, b.date_time AS bid_date_time, row_number() OVER (PARTITION BY a.id ORDER BY b.price DESC, b.date_time ASC) AS rownum FROM auction a JOIN bid b ON a.id = b.auction AND b.date_time BETWEEN a.date_time AND a.expires) WHERE rownum <= 1", "by key", k("a window function over auction looks across its rows, each id's apart: the ones a delete or an update touches are worked out again; while rows are only added to auction or bid, and to no other table it reads, each key's first row is kept from the change (an added row goes in only ahead of its key's first)")),
            ("q13", "SELECT b.auction, b.bidder, b.price, b.date_time, s.label FROM bid b JOIN side_input s ON b.auction % 10000 = s.id", "incremental", None),
            // random_views.py's joins (`{x}` = 50, `{c}` = 'a')
            ("j_rows", "SELECT o.id, o.c, o.amount, m.who FROM o JOIN m ON o.g = m.g WHERE o.c <> 'a'", "incremental", None),
            ("j_left", "SELECT o.id, o.amount, m.who FROM o LEFT JOIN m ON o.g = m.g WHERE o.amount > 50", "incremental", None),
            ("j_distinct", "SELECT DISTINCT m.who, o.c FROM o JOIN m ON o.g = m.g", "incremental", None),
            ("j_ranked", "SELECT g, amount, who FROM (SELECT o.g, o.amount, m.who, row_number() OVER (PARTITION BY o.g ORDER BY o.amount DESC NULLS LAST, o.id, m.who) AS place FROM o JOIN m ON o.g = m.g) WHERE place <= 2", "by key", k("a window function over o looks across its rows, each g's apart: the ones a change touches are worked out again")),
            ("j_sums", "SELECT o.c, count(*) AS n, sum(o.amount) AS s FROM o JOIN m ON o.g = m.g GROUP BY o.c", "incremental", None),
            // M10a's keyed views (random_views.py's, harness.py flows()' `newest`): their options in `keyed` above
            ("rv_keyed", "SELECT g, c, id, amount FROM o WHERE amount > 50", "by key", k("a window function over o looks across its rows, each g, c's apart: the ones a delete or an update touches are worked out again; while rows are only added, each key's first row is kept from the change (an added row goes in only ahead of its key's first)")),
            ("newest", "SELECT id, city, at FROM customer_changes", "by key", k("a window function over customer_changes looks across its rows, each id's apart: the ones a delete or an update touches are worked out again; while rows are only added, each key's newest row is kept from the change (an added row takes its key's place)")),
            // (outer joins, F2: a view whose source an outer join pads runs whole; one that keeps every source row is kept)
            ("rv_left_rows", "SELECT o.id, o.amount, m.who FROM o LEFT JOIN m ON o.g = m.g WHERE o.amount > 50", "incremental", None),
            ("rv_left_groups", "SELECT o.c, count(*) AS n, count(m.who) AS nw, sum(o.amount) AS s FROM o LEFT JOIN m ON o.g = m.g GROUP BY o.c", "incremental", None),
            ("rv_left_null_groups", "SELECT m.who, count(*) AS n, sum(o.amount) AS s FROM o LEFT JOIN m ON o.g = m.g GROUP BY m.who", "incremental", None),
            ("rv_right_groups", "SELECT m.g, m.who, count(o.id) AS n, max(o.amount) AS hi FROM o RIGHT JOIN m ON o.g = m.g GROUP BY m.g, m.who", "full", w("a RIGHT JOIN gives rows without one of o's rows")),
            ("rv_full_groups", "SELECT coalesce(o.g, m.g) AS g, count(o.id) AS n, count(m.who) AS nw, sum(o.amount) AS s FROM o FULL JOIN m ON o.g = m.g GROUP BY coalesce(o.g, m.g)", "full", w("a FULL JOIN gives rows without one of o's rows")),
            ("rv_right_rows", "SELECT o.id, o.amount, m.who FROM o RIGHT JOIN m ON o.g = m.g", "full", w("a RIGHT JOIN gives rows without one of o's rows")),
            ("rv_full_rows", "SELECT o.id, o.c, m.g AS mg, m.who FROM o FULL JOIN m ON o.g = m.g WHERE o.amount > 50 OR o.id IS NULL", "full", w("a FULL JOIN gives rows without one of o's rows")),
            ("full_of_view", "SELECT coalesce(o.g, s.region) AS g, count(o.id) AS n FROM o FULL JOIN silver s ON o.g = s.region GROUP BY coalesce(o.g, s.region)", "full", w("a FULL JOIN gives rows without one of o's rows")),
            ("twice", "SELECT m2.who, count(*) AS n FROM o JOIN m m1 ON o.g = m1.g JOIN m m2 ON m1.g = m2.g GROUP BY m2.who", "incremental", None),
        ];
        let node = crate::auth::Principal::node();
        // (M10a: a view of each key's newest row, what goes before its AS)
        let keyed = |name: &str| match name {
            "rv_keyed" => " (PRIMARY KEY (g, c)) WITH (sequence_by = id)",
            "newest" => " (PRIMARY KEY (id))",
            _ => "",
        };
        let mut moved = vec![];
        for (name, sql, refresh, reason) in shapes {
            let create = format!("CREATE MATERIALIZED VIEW {name}{} AS {sql}", keyed(name));
            let Some(Stmt::Ddl(ds)) = crate::write::parse(&create) else { panic!("{create}") };
            let d = ds.into_iter().next().unwrap();
            let Ddl::CreateMaterialized { sql: query, options, .. } = &d else { panic!("{create}") };
            let query = query.clone();
            // (a keyed view's query as made decides on it: wrapped by `views::newest_query`, from the options `ddl::apply`
            // hands `views::create`)
            let o = crate::views::options(options)?;
            let query = match &o.newest {
                Some(n) => crate::views::newest_query(&lake, &query, n, o.versions.as_ref(), &node.scope).await?,
                None => query,
            };
            let (plan, source, looks_up) = seen(&lake, &query).await?;
            crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
            let v = lake.cat.get::<View>(&crate::views::view_key(name)).await?.with_context(|| format!("no view {name}"))?;
            let today = (v.rerun.as_ref().map_or("incremental", |r| if r.full.is_some() { "full" } else { "by key" }).to_string(), v.rerun.as_ref().map(|r| r.reason.clone()));
            if today != (refresh.to_string(), reason.clone()) {
                moved.push(format!("{name}: {today:?}, not {:?}", (refresh, reason)));
            }
            let got = way(&plan, &source);
            let noted = || note(source.kept.as_ref().map_or(&plan, |(k, _)| k), &looks_up);
            assert_eq!((got.refresh().to_string(), got.reason.clone()), today, "{name}: the walk picks what made picked: {sql}\n{:#?}", got.nodes);
            match name {
                "q0" => assert_eq!((got.step, got.cause.clone(), noted()), (None, None, None)),
                "h2" => assert_eq!((got.step, got.cause.clone()), (Some(Step::Source), Some("customers_history is a history view, whose __start_at and __end_at are worked out as it is read".to_string()))),
                "counted" => assert_eq!((got.step, got.cause.clone()), (Some(Step::Kept), source.kept.as_ref().err().cloned())),
                "ranked" => assert_eq!((got.step, got.cause.clone()), (Some(Step::Across), Some("ORDER BY or LIMIT over orders looks across its rows".to_string()))),
                "med_top" => assert_eq!((got.step, got.cause.clone()), (Some(Step::Replaced), Some("med_o runs its query again".to_string()))),
                "rv_full_rows" => assert_eq!((got.step, got.cause.clone()), (Some(Step::Across), Some("a FULL JOIN gives rows without one of o's rows".to_string()))),
                // (the notes: what a view kept from each change works out again beyond its own write's rows)
                "rv_left_null_groups" => assert_eq!(noted(), None),
                "twice" => assert_eq!(noted().as_deref(), Some("m is read on both sides of a join, so a write to m works the whole query out again")),
                _ => {}
            }
            // (Top marks exactly a first-rows view's nodes: those of a view whose reason keeps first rows from the change)
            let topped: Vec<(String, Option<String>)> = got.nodes.iter().filter(|n| n.rule == Rule::Top).map(|n| (n.kind.clone(), n.why.clone())).collect();
            assert_eq!(!topped.is_empty(), got.reason.as_deref().is_some_and(|r| r.contains("while rows are only added")), "{name}: Top marks a first-rows view's nodes\n{:#?}", got.nodes);
            let first = |kind: &str, said: &str| (kind.to_string(), Some(said.to_string()));
            match name {
                "q18" => assert_eq!(topped, vec![first("window", "each key's first row is kept from the change (an added row goes in only ahead of its key's first)")]),
                "ranked" => assert_eq!(topped, vec![first("limit", "the first 2 rows are kept from the change (an added row goes in only ahead of the 2nd)"), first("sort", "the first 2 rows are kept from the change (an added row goes in only ahead of the 2nd)")]),
                "newest" => assert_eq!(topped, vec![first("window", "each key's newest row is kept from the change (an added row takes its key's place)")]),
                _ => {}
            }
        }
        assert!(moved.is_empty(), "made's way, as G1a pinned it:\n{}", moved.join("\n"));
        Ok(())
    }

    /// J8 piece 2 (P7, Q6): a GROUP BY over joins that needs every row of a group is kept by key when it moves at ticks
    /// (`Source::ticks`); one that moves with every commit runs whole, in its words of before; one joining a plain view
    /// too (Q8): written in (`views::written_in`, as `views::made` reads it), the view's table is the query's own, cut like
    /// any (`rerun::joins` refuses only a stored view it still reads through, planned as its session opens).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_group_by_over_joins_is_kept_by_key_at_ticks() -> Result<()> {
        let lake = Lake::open(&format!("memory://joined-ticks-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "o", r#"{"columns": [["id", "Int64"], ["g", "Utf8"], ["amount", "Int64"]]}"#).await?;
        crate::write::create_table(&lake, "m", r#"{"columns": [["g", "Utf8"], ["who", "Utf8"]]}"#).await?;
        let Some(Stmt::Ddl(ds)) = crate::write::parse("CREATE VIEW sm AS SELECT g, who FROM m") else { panic!("a plain view") };
        crate::ddl::apply(&lake, ds.into_iter().next().unwrap(), &crate::auth::Principal::node()).await?;
        let said = |w: Way| (w.refresh().to_string(), w.reason);
        let need = "median() needs every row of a group";
        let (plan, mut source, _) = seen(&lake, "SELECT m.who, median(o.amount) AS med FROM o JOIN m ON o.g = m.g GROUP BY m.who").await?;
        assert_eq!(said(way(&plan, &source)), ("full".to_string(), Some(format!("{need}, and it reads more than one table: the whole query is run again"))), "with every commit");
        source.ticks = true;
        assert_eq!(said(way(&plan, &source)), ("by key".to_string(), Some(format!("{need}: the groups a change touches are worked out again"))), "at ticks");
        let (plan, mut source, _) = seen(&lake, "SELECT sm.who, median(o.amount) AS med FROM o JOIN sm ON o.g = sm.g GROUP BY sm.who").await?;
        source.ticks = true;
        assert_eq!(said(way(&plan, &source)), ("by key".to_string(), Some(format!("{need}: the groups a change touches are worked out again"))), "through a plain view");
        Ok(())
    }

    /// G1d: from the change a run reads at least the change and its written rows again (once, when a WHERE under the view's
    /// keys may leave them out), whole at most its tables' rows and the view's: whole only when the first passes three
    /// quarters of the second.
    #[test]
    fn pick_runs_whole_when_the_change_is_most_of_the_table() {
        let c = |wrote, took, tables, view| Change { wrote, took, tables, view, ..Default::default() };
        let (p, why) = pick(&c(900, 0, 1_000, 10));
        assert_eq!((p, why.as_str()), (Pick::Whole, "900 rows written and 0 taken out since its last run, most of what it reads: run whole (at most 1010 rows read; from the change, at least 1800)"));
        let (p, why) = pick(&c(100, 0, 1_000, 10));
        assert_eq!((p, why.as_str()), (Pick::Change, "100 rows written and 0 taken out since its last run: the keys they touch are worked out again (at least 200 rows read; whole, at most 1010)"));
        let (p, why) = pick(&Change { cut: true, ..c(700, 0, 1_000, 10) });
        assert_eq!((p, why.as_str()), (Pick::Change, "700 rows written and 0 taken out since its last run: the keys they touch are worked out again (at least 700 rows read; whole, at most 1010)"), "a WHERE under its keys: the rows written count once");
        assert_eq!(pick(&c(700, 0, 1_000, 10)).0, Pick::Whole, "the same rows, each read again at its keys");
        assert_eq!(pick(&c(1_000, 1_000, 1_000, 10)).0, Pick::Whole, "another engine rewrote every file: each taken out and put in again");
        assert_eq!(pick(&c(200, 200, 1_000, 100)).0, Pick::Change, "a fifth of its rows replaced");
        assert_eq!(pick(&c(150, 0, 300, 100)).0, Pick::Change, "three quarters of a whole run's is a tie: it stays with the change");
        assert_eq!(pick(&c(151, 0, 300, 100)).0, Pick::Whole, "past three quarters");
        assert_eq!(pick(&c(250, 0, 400, 100)).0, Pick::Whole, "even with a whole run: the touched keys' old rows, uncounted, would pass it");
        let (p, why) = pick(&c(300_000, 0, 500_601, 200_201));
        assert_eq!((p, why.as_str()), (Pick::Whole, "300000 rows written and 0 taken out since its last run, most of what it reads: run whole (at most 700802 rows read; from the change, at least 600000)"), "the never-slower bench's window view (it read 1.31 times a whole run's bytes from its change)");
        assert_eq!(pick(&c(0, 1_000, 0, 10)).0, Pick::Whole, "another engine took every file out: the view's rows go, read whole");
    }

    /// J8 piece 2 (P6): a GROUP BY over joins from its change reads, besides the change, what its steps read beside it
    /// (`others`) and its work-out at the touched keys (`at_keys`): whole once those pass three quarters of a whole run; a
    /// tie stays with the change.
    #[test]
    fn pick_weighs_what_a_joins_steps_and_work_out_read() {
        let c = Change { wrote: 3, took: 2, tables: 1_000, view: 100, cut: true, ..Default::default() };
        assert_eq!(c.from_change(), 5);
        assert_eq!(pick(&Change { others: 50, at_keys: 770, ..c }).0, Pick::Change, "825 against 1,100: three quarters");
        assert_eq!(pick(&Change { others: 50, at_keys: 771, ..c }).0, Pick::Whole);
        let (p, why) = pick(&Change { others: 10, at_keys: 30, ..c });
        assert!(p == Pick::Change && why.contains("at least 45 rows read; whole, at most 1100"), "{why}");
        assert_eq!(Change { others: u64::MAX, at_keys: 1, ..c }.from_change(), u64::MAX, "saturates, never wraps");
    }

    /// J8 P9 (P8's finding): a GROUP BY over joins reads its log's part of its change to weigh it only where that read is
    /// at most a fifth of a whole run's; a tie stays with the change.
    #[test]
    fn a_joins_change_is_read_to_weigh_only_below_a_fifth_of_whole() {
        let c = Change { wrote: 60, took: 40, tables: 900, view: 100, cut: true, ..Default::default() };
        assert_eq!(weighable(200, &c).0, Pick::Change, "200 against a fifth of 1,000");
        assert_eq!(weighable(201, &c).0, Pick::Whole, "201 against 200");
        let (p, why) = weighable(700, &c);
        assert_eq!((p, why.as_str()), (Pick::Whole, "60 rows written and 40 taken out since its last run: weighing its joins would read 700 rows of its log, more than a fifth of a whole run's (1000): run whole"));
        assert_eq!(weighable(u64::MAX, &c).0, Pick::Whole);
    }
}
