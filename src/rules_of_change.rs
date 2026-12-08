//! The rules of change (step 11, G1; redesign.md's step-11 row): how each kind of plan node takes a change of its input,
//! and which aggregates add up, in the registry (`ChangeRules`), so an extension's node or aggregate brings its own; and a
//! view's way from a walk of its plan (`way`): kept from each change (row by row, or adding up), by key, or run whole,
//! and why, in the words `pondra.flows.reason` says. G1a: only its tests ask `way`, which hold it to what `views::made`
//! picks; G1b makes `made` ask it.
#![cfg_attr(not(test), allow(dead_code))] // (G1a: `way` is its tests' until `views::made` asks it, G1b)
use crate::registry::{Registry, Section};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::TableReference;
use datafusion::logical_expr::{Aggregate, Distinct, Expr, JoinType, LogicalPlan};

/// How a plan node takes a change of its input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rule {
    /// Row by row: a changed row's own rows (a scan, SELECT, WHERE, UNION ALL, unnest).
    OnChange,
    /// Adds up: partial rows merged as they are read (`finish::merged`), a change's old rows taken back (a GROUP BY of
    /// aggregates that add up, DISTINCT).
    AddsUp,
    /// The join rule, ΔA ⋈ B@new + A@old ⋈ ΔB: a change of either side joined with the other's rows (M18's two paths,
    /// one function at G1c; outer joins F2).
    Join,
    /// By key: the keys a change touches worked out again (a window, an aggregate that needs every row of its group).
    ByKey,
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

/// An aggregate that adds up: a view's table keeps its partial rows as they come (`views::merges`, `finish::split`). One
/// with no entry needs every row of its group: kept by key. (How its partial column merges comes with the piece that
/// makes `merges` and `finish::Parts::of` read this table.)
pub struct AggregateRule {
    pub name: &'static str,
    /// The extension that adds it.
    pub extension: &'static str,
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
            if let Some(o) = self.aggregates[..i].iter().find(|o| o.name == a.name) {
                return Err(format!("{}() has two rules ({} and {})", a.name, o.extension, a.extension));
            }
            if a.extension != "engine" {
                return Err(format!("{}() from {}: a view's table can't merge an extension's aggregate yet (views::merges and finish::split keep their own lists)", a.name, a.extension));
            }
        }
        Ok(())
    }
}

impl ChangeRules {
    /// One more node kind's rule.
    pub fn add_node(&mut self, n: &'static NodeRule) { self.nodes.push(n) }
    /// One more aggregate that adds up.
    pub fn add_aggregate(&mut self, a: &'static AggregateRule) { self.aggregates.push(a) }
    /// The rule of nodes of `kind`.
    pub fn node(&self, kind: &str) -> Option<&'static NodeRule> { self.nodes.iter().copied().find(|n| n.kind == kind) }
    /// Aggregate `name`'s entry, if it adds up.
    pub fn aggregate(&self, name: &str) -> Option<&'static AggregateRule> { self.aggregates.iter().copied().find(|a| a.name == name) }

    /// The first of an aggregate node's aggregates that needs every row of its group, as `rerun::needs` says it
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

/// The core's node rules: every kind `kind` names. `words` are how `rerun::across` names a node that looks across its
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
    NodeRule { kind: "full join", rule: Rule::Join, words: "FULL JOIN", extension: "engine" }, // (a change of its source refused, `views::unfollowable`, until F2)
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

/// The aggregates a view's table keeps as rows arrive (`views::merges`, `finish::split`).
static AGGREGATES: &[AggregateRule] = &[
    AggregateRule { name: "count", extension: "engine" },
    AggregateRule { name: "sum", extension: "engine" },
    AggregateRule { name: "min", extension: "engine" },
    AggregateRule { name: "max", extension: "engine" },
    AggregateRule { name: "avg", extension: "engine" },
    AggregateRule { name: "stddev", extension: "engine" },
    AggregateRule { name: "stddev_pop", extension: "engine" },
    AggregateRule { name: "var", extension: "engine" },
    AggregateRule { name: "var_pop", extension: "engine" },
    AggregateRule { name: "variance", extension: "engine" },
    AggregateRule { name: "bool_and", extension: "engine" },
    AggregateRule { name: "bool_or", extension: "engine" },
    AggregateRule { name: crate::finish::MOMENTS, extension: "engine" },
    AggregateRule { name: crate::fvar::MEAN_PARTS, extension: "engine" },
    AggregateRule { name: crate::fvar::VAR_PARTS, extension: "engine" },
];

/// Each node of `plan`, top down, subqueries included (`apply_with_subqueries`, as `rerun::needs` and `rerun::across`
/// walk), with its rule; `of` is the view's source, which `Node::reads` marks.
fn walk(plan: &LogicalPlan, of: &TableReference) -> Vec<Node> {
    let rules = crate::registry::get().section::<ChangeRules>();
    let mut nodes = vec![];
    let _ = plan.apply_with_subqueries(|n| {
        nodes.push(ruled(n, rules, of));
        Ok(TreeNodeRecursion::Continue)
    });
    nodes
}

/// A node of a view's plan, with its rule (`walk`).
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    /// Its kind (`kind`).
    pub kind: String,
    pub rule: Rule,
    /// Why its rule isn't its kind's, in today's words: an aggregate that needs every row ("median() needs every row
    /// of a group").
    pub why: Option<String>,
    /// How a reason names it: its entry's `words`, or its kind when it has none.
    pub words: String,
    /// It reads the view's source: a scan of it, itself or under it.
    pub reads: bool,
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
    Node { rule: if why.is_some() { Rule::ByKey } else { rule }, why, words, reads: reads(n, of), kind }
}

/// What makes a view look across rows of its source `of` that each write's rows alone can't answer (`rerun::across`,
/// which asks this): reading it twice, or below the view's own GROUP BY if it has one, the first node that reads it and
/// whose rule isn't row by row or the join's ("a window function over o looks across its rows").
pub fn across(plan: &LogicalPlan, of: &TableReference) -> Option<String> {
    let mut scans = 0;
    let _ = plan.apply_with_subqueries(|n| {
        scans += matches!(n, LogicalPlan::TableScan(t) if t.table_name.resolved_eq(of)) as usize;
        Ok(TreeNodeRecursion::Continue)
    });
    if scans > 1 {
        return Some(format!("it reads {of} twice"));
    }
    walk(own_group_by(plan).unwrap_or(plan), of).into_iter().find(|n| n.reads && !matches!(n.rule, Rule::OnChange | Rule::Join)).map(|n| format!("{} over {of} looks across its rows", n.words))
}

/// Does `n` read table `of`: a scan of it, `n` or under it, subqueries included (`rerun::across`' test)?
fn reads(n: &LogicalPlan, of: &TableReference) -> bool {
    let mut found = false;
    let _ = n.apply_with_subqueries(|p| {
        found = matches!(p, LogicalPlan::TableScan(t) if t.table_name.resolved_eq(of));
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// The rows under the view's own GROUP BY (under its SELECT, HAVING, ORDER BY and LIMIT); None without one
/// (`rerun::across`' `below`, which G1b deletes).
fn own_group_by(p: &LogicalPlan) -> Option<&LogicalPlan> {
    match p {
        LogicalPlan::Aggregate(a) => Some(&a.input),
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) => own_group_by(p.inputs()[0]),
        _ => None,
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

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

    /// Each node's (kind, rule, reads) as `walk` gives them, top down.
    fn shape(plan: &LogicalPlan, of: &TableReference) -> Vec<(String, Rule, bool)> {
        walk(plan, of).into_iter().map(|n| (n.kind, n.rule, n.reads)).collect()
    }

    #[tokio::test]
    async fn each_node_takes_its_kinds_rule() -> datafusion::common::Result<()> {
        let of = crate::query::table_ref("o");
        let s = |k: &str, r: Rule, reads: bool| (k.to_string(), r, reads);

        let p = planned("SELECT g, median(amount) AS m FROM o WHERE amount > 0 GROUP BY g").await?;
        assert_eq!(shape(&p, &of), vec![s("projection", Rule::OnChange, true), s("aggregate", Rule::ByKey, true), s("filter", Rule::OnChange, true), s("scan", Rule::OnChange, true)]);
        let agg = walk(&p, &of).into_iter().find(|n| n.kind == "aggregate").unwrap();
        assert_eq!(agg.why.as_deref(), Some("median() needs every row of a group"));
        assert_eq!(agg.why, crate::rerun::needs(&p)); // (rerun::needs reads the same table)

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
        assert_eq!(across(&p, &of), None);
        assert_eq!(across(&planned("SELECT id, sum(amount) OVER (PARTITION BY g) AS s FROM o").await?, &of), Some("a window function over o looks across its rows".to_string())); // (with its ORDER BY, the sort above it is named first, as `rerun::across` always did)
        assert_eq!(across(&planned("SELECT id FROM o ORDER BY id LIMIT 3").await?, &of), Some("ORDER BY or LIMIT over o looks across its rows".to_string()));
        assert_eq!(across(&planned("SELECT id FROM o WHERE amount > (SELECT avg(amount) FROM o)").await?, &of), Some("it reads o twice".to_string()));
        assert_eq!(across(&planned("SELECT o.id, m.who FROM o JOIN m ON o.g = m.g").await?, &of), None);
        Ok(())
    }

    #[test]
    fn an_extensions_aggregate_is_refused() {
        let mut rules = ChangeRules::default();
        rules.add_aggregate(&AggregateRule { name: "x", extension: "ext" });
        let err = rules.check(&Registry::build(&[])).unwrap_err();
        assert!(err.starts_with("x() from ext: a view's table can't merge an extension's aggregate yet"), "{err}");
    }
}
