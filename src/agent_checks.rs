//! The checks on a query's SQL (semantic S3-7): what a query may say that its answer doesn't mean, told as a notice, or
//! refused under `MEASURE_CHECKS ERROR`. Two are looked for here. An aggregate that counts a row of one table once per row
//! of another it joins to (`sum(o.amount)` over the orders joined to their lines: `fan_out`). And an aggregate that is,
//! by its text, a measure a view with measures already has (`sum(amount)` over `orders` when `sales` has
//! `sum(amount) AS MEASURE revenue` over `orders`): the answer is right, but the measure is the one to ask for.
//! The pass never changes the tree.

use pondra_base::sorts::Sorts;
use crate::front::{Facts, Front, Relation, TreePass};
use crate::measure_views::Definition;
use crate::measures::last_part;
use crate::table_record::Kind;
use crate::text;
use crate::users::Checks;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, DuplicateTreatment, Expr, Select, SelectItem, Statement, TableFactor, Visitor};
use futures::future::BoxFuture;
use regex::Regex;
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

/// The aggregates that count each of a row's values once per row they meet, so a join that repeats a row counts it again
/// (`fan_out`), and that a measure may be the hand-computed form of (`hand_measures`). `min`, `max` and the rest say the
/// same whatever is repeated, so they are not here.
const COUNTING: &[&str] = &["sum", "avg", "count", "string_agg", "array_agg", "listagg", "group_concat"];

/// A call of one of `COUNTING`.
static CALL: crate::text::Look = crate::text::Look::new(COUNTING, || Regex::new(&format!(r"(?i)\b({})\s*\(", COUNTING.join("|"))).expect("a regex"));

/// The look that has the front read a text for `fan_out`: a call of one of `COUNTING` and a JOIN, or a comma between two
/// FROM items. Its trigger is the aggregates' names, so the look is asked only of a text that names one.
pub(crate) fn look() -> crate::passes::Pass {
    crate::passes::Pass { name: "agent_checks.joins", order: 46, words: COUNTING.to_vec(), marks: vec![], literals: false, run: crate::passes::Run::Wants(joins) }
}

/// Does `sql` join two things and call one of `COUNTING`? A comma between two items after a FROM counts as a join.
fn joins(sql: &str) -> bool {
    static JOINED: crate::text::Look = crate::text::Look::new(&["join", ","], || Regex::new(r"(?i)\bjoin\b|\bfrom\s+[^;()]*?\w\s*,\s*\w").expect("a regex"));
    CALL.is_match(sql) && JOINED.is_match(sql)
}

/// Whether the front reads `sql` for `hand_measures` (through `measures::wanted`): it calls one of `COUNTING` and names a
/// table that a view with measures reads alone (`alone`). A lake with no such view never reads a text for it.
pub(crate) fn hand_wanted(sql: &str, views: &HashMap<String, Arc<Definition>>) -> bool {
    !views.is_empty() && CALL.is_match(sql) && views.values().any(|d| alone(d).is_some_and(|t| text::mentions(sql, last_name(&t))))
}

/// The pass (`agent_checks.check`): it reads each query of the statements and tells what `fan_out` and `hand_measures`
/// find in it at the session's `MEASURE_CHECKS` level (`set::tell_checks`): a warning for each, or the first refused with
/// SQLSTATE 42000. It runs on every tree the front reads (its looks are the reasons the front reads one: `look`,
/// `hand_wanted`), and never changes it.
pub(crate) fn tree_pass() -> TreePass { TreePass { name: "agent_checks.check", order: 17, looks: &[], run: tree } }

fn tree<'a, 'f>(front: &'a (dyn Front + 'static), stmts: &'a mut [Statement], facts: &'a Facts<'f>) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let level = front.measure_checks();
        if level == Checks::Off {
            return Ok(false);
        }
        let mut seen = Seen { views: &facts.measure_views, found: vec![], tables: BTreeSet::new(), joins: false, counts: false, ctes: BTreeSet::new() };
        let asked = || stmts.iter().filter(|s| checked(s));
        for stmt in asked() {
            let _ = crate::walk::visit(stmt, &mut seen); // (every SELECT of the query: its CTEs and subqueries too)
        }
        let Seen { mut found, tables, joins, counts, .. } = seen;
        if joins && counts {
            let keyed = front.key_facts(tables).await?; // (one read for every join of the statement)
            if keyed.values().flatten().any(|c| c.kind == Kind::ForeignKey) {
                let mut columns = HashMap::new();
                for table in keyed.keys() {
                    if let Some(Relation::Columns(cols)) = front.relation(table).await {
                        columns.insert(table.clone(), cols.into_iter().map(|(name, ..)| name).collect());
                    }
                }
                found.extend(asked().flat_map(|s| crate::fan_out::found(s, &keyed, &columns)));
            }
        }
        crate::set::tell_checks(level, found)?;
        Ok(false)
    })
}

/// The statements whose queries the checks read: a query, and the query an INSERT or a CREATE TABLE … AS runs, which an
/// agent's answer reaches as well (12-06 audit M11).
fn checked(s: &Statement) -> bool {
    match s {
        Statement::Query(_) => true,
        Statement::Insert(i) => i.source.is_some(),
        Statement::CreateTable(c) => c.query.is_some(),
        _ => false,
    }
}

/// What a walk of a statement's SELECTs finds: `hand_measures`' findings; the relations it names, whether one of them joins two
/// items and whether one calls one of `COUNTING` (what `fan_out` is asked for); and the names of the statement's CTEs, which a
/// FROM reads as their own rows, not a table's.
struct Seen<'v> {
    views: &'v HashMap<String, Arc<Definition>>,
    found: Vec<String>,
    tables: BTreeSet<String>,
    joins: bool,
    counts: bool,
    ctes: BTreeSet<String>,
}

impl Visitor for Seen<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        // (a query's WITH comes before the SELECTs that read it: the walk visits a query before its parts)
        self.ctes.extend(query.with.iter().flat_map(|w| w.cte_tables.iter().map(|c| text::ident(&c.alias.name).to_lowercase())));
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, name: &ast::ObjectName) -> ControlFlow<()> {
        self.tables.insert(text::object(name));
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        self.counts |= matches!(e, Expr::Function(f) if counting(f));
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if !self.views.is_empty() {
            self.found.extend(hand_measures(select, self.views, &self.ctes));
        }
        self.joins |= select.from.iter().map(|f| 1 + f.joins.len()).sum::<usize>() >= 2;
        ControlFlow::Continue(())
    }
}

/// The last part of a table's name as text (`orders` of `public.orders`), unquoted.
pub(crate) fn last_name(table: &str) -> &str { table.rsplit('.').next().unwrap_or(table).trim_matches('"') }

/// The expressions a select's items show (`SELECT a, b AS c`).
fn projected(select: &Select) -> Vec<&Expr> {
    select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
            _ => None,
        })
        .collect()
}

/// Whether `f` is a call of one of `COUNTING`, not DISTINCT (`count(DISTINCT x)` counts a value once, whatever it meets).
pub(crate) fn counting(f: &ast::Function) -> bool {
    let ast::FunctionArguments::List(args) = &f.args else { return false };
    !matches!(args.duplicate_treatment, Some(DuplicateTreatment::Distinct)) && COUNTING.contains(&text::object(&f.name).to_lowercase().as_str())
}

/// The calls of `COUNTING` in an expression (`counting`).
fn counting_calls(e: &Expr, out: &mut Vec<ast::Function>) {
    let _ = crate::walk::visit_expressions(e, |x| {
        if let Expr::Function(f) = x {
            if counting(f) {
                out.push(f.clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// An aggregate over one table `t` whose text, with every qualifier cut, is a measure's expression of a view
/// with measures over `t` alone (no FROM but `t`, no WHERE of its own: `alone`), when the view can answer the query: each
/// column it groups by or filters on is one of the view's dimensions (`by_dimensions`; `SELECT status, count(*) FROM
/// orders GROUP BY status` is not told of a view with no `status`, since `MEASURE` there can't say it: 12-06 audit M11). A
/// query that reads such a view itself is not told, nor a CTE named as `t`, and a private measure (one only the view's
/// other measures read) is never offered.
fn hand_measures(select: &Select, views: &HashMap<String, Arc<Definition>>, ctes: &BTreeSet<String>) -> Vec<String> {
    let [from] = select.from.as_slice() else { return vec![] };
    let TableFactor::Table { name, args: None, .. } = &from.relation else { return vec![] };
    if !from.joins.is_empty() || (name.0.len() == 1 && ctes.contains(&last_part(name).to_lowercase())) {
        return vec![];
    }
    let used = grouped_and_filtered(select);
    let table = text::object(name);
    if views.keys().any(|v| v.eq_ignore_ascii_case(&table)) {
        return vec![];
    }
    let calls = {
        let mut calls = vec![];
        projected(select).into_iter().for_each(|e| counting_calls(e, &mut calls));
        calls
    };
    // (the shortest name first, then by name, so the words come in the same order every time: a view of another lake is in
    // `views` by two names, `l.v` and `l.public.v`, and one of the branch a session's path is on besides by the base's `v`)
    let mut names: Vec<&String> = views.keys().collect();
    names.order_by_key(|v| (v.matches('.').count(), v.as_str()));
    let table = last_name(&table); // (by its own name, as the query most likely wrote it: a session's path writes it in full)
    let mut out: Vec<String> = vec![];
    for call in &calls {
        let want = cut(&Expr::Function(call.clone()));
        let mut told: Vec<String> = vec![]; // (a view's measure once, by its shortest name)
        for view in &names {
            let def = &views[*view];
            if alone(def).is_none_or(|t| !last_name(&t).eq_ignore_ascii_case(table)) || !by_dimensions(def, &used) {
                continue;
            }
            for (m, e) in def.measures.iter().filter(|(m, _)| !def.private.contains(m)) {
                let said = format!("{}.{m}", last_name(view)).to_lowercase();
                if cut(e) == want && !told.contains(&said) {
                    out.push(format!("{call} over {table} is the measure {m} of {view}: SELECT MEASURE({m}) … FROM {view}"));
                    told.push(said);
                }
            }
        }
    }
    out
}

/// The columns a select groups by or filters on, each by its last name part in lower case: its GROUP BY's (a position,
/// `GROUP BY 1`, the select item's; GROUP BY ALL every item's but the aggregates), the items' outside any aggregate,
/// and its WHERE's.
fn grouped_and_filtered(select: &Select) -> BTreeSet<String> {
    let items = projected(select);
    let mut read: Vec<&Expr> = select.selection.iter().collect();
    match &select.group_by {
        ast::GroupByExpr::Expressions(es, _) => {
            for e in es {
                let position = match e {
                    Expr::Value(v) => match &v.value {
                        ast::Value::Number(n, _) => n.parse::<usize>().ok(),
                        _ => None,
                    },
                    _ => None,
                };
                read.push(position.and_then(|n| n.checked_sub(1)).and_then(|i| items.get(i).copied()).unwrap_or(e));
            }
        }
        ast::GroupByExpr::All(_) => {}
    }
    let mut out = BTreeSet::new();
    let mut columns = |e: &Expr| {
        let _ = crate::walk::visit_expressions(e, |x| {
            match x {
                Expr::Identifier(i) => {
                    out.insert(text::ident(i).to_lowercase());
                }
                Expr::CompoundIdentifier(p) => {
                    out.insert(p.last().map(|i| text::ident(i).to_lowercase()).unwrap_or_default());
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
    };
    read.into_iter().for_each(&mut columns);
    // (an item outside any aggregate is a grouped column too, GROUP BY ALL's among them)
    for item in items.into_iter().filter(|e| !aggregated(e)) {
        columns(item);
    }
    out
}

/// Whether an expression calls an aggregate anywhere (one of `COUNTING`, or min, max and the like): such an item is
/// worked out per group, not grouped by.
fn aggregated(e: &Expr) -> bool {
    static AGGREGATES: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(r"(?i)^(?:{}|min|max|bool_and|bool_or|every|any_value|first|last|median|mode|stddev\w*|var\w*)$", COUNTING.join("|"))).expect("a regex")
    });
    let mut found = false;
    let _ = crate::walk::visit_expressions(e, |x| {
        found |= matches!(x, Expr::Function(f) if AGGREGATES.is_match(&text::object(&f.name)));
        ControlFlow::<()>::Continue(())
    });
    found
}

/// Whether each of `used` is a dimension of the view: by its name, or as the column its expression is (`d` of
/// `SELECT status AS d`, and `status` of it too).
fn by_dimensions(def: &Definition, used: &BTreeSet<String>) -> bool {
    used.iter().all(|c| def.dimensions.iter().any(|(name, e)| name.eq_ignore_ascii_case(c) || cut(e) == *c))
}

/// The table a view with measures reads alone, with no WHERE of its own: None for one that joins, or filters its rows.
fn alone(def: &Definition) -> Option<String> {
    match def.select.from.as_slice() {
        [only] if only.joins.is_empty() && def.select.selection.is_none() => match &only.relation {
            TableFactor::Table { name, args: None, .. } => Some(text::object(name)),
            _ => None,
        },
        _ => None,
    }
}

/// An expression's text with every qualified column cut to its last part, in lower case: what a measure and a call of it
/// are compared by (`sum(o.amount)` and `sum(amount)` are both `sum(amount)`).
fn cut(e: &Expr) -> String {
    let mut e = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        let last = match &*x {
            Expr::CompoundIdentifier(p) => p.last().cloned(),
            _ => None,
        };
        if let Some(last) = last {
            *x = Expr::Identifier(last);
        }
        ControlFlow::<()>::Continue(())
    });
    e.to_string().to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{ast::SetExpr, dialect::GenericDialect, parser::Parser};

    /// The one SELECT of `sql`.
    fn select(sql: &str) -> Select {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parses");
        match stmts.pop() {
            Some(Statement::Query(q)) => match *q.body {
                SetExpr::Select(s) => *s,
                _ => panic!("a SELECT: {sql}"),
            },
            _ => panic!("a query: {sql}"),
        }
    }

    fn hand(sql: &str, views: &HashMap<String, Arc<Definition>>) -> Vec<String> { hand_measures(&select(sql), views, &BTreeSet::new()) }

    /// `sales`, a view with a measure over `orders` alone.
    fn sales() -> HashMap<String, Arc<Definition>> {
        let stored = crate::parsed::read("SELECT region, sum(amount) AS MEASURE revenue FROM orders")
            .expect("reads")
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>()
            .join("; ");
        HashMap::from([("sales".to_string(), Arc::new(Definition::parse(&stored).expect("parses").expect("has measures")))])
    }

    #[test]
    fn a_hand_computed_measure_is_told_with_its_view() {
        let found = hand("SELECT region, sum(o.amount) FROM orders o GROUP BY region", &sales());
        assert_eq!(found, vec!["sum(o.amount) over orders is the measure revenue of sales: SELECT MEASURE(revenue) … FROM sales".to_string()]);
    }

    #[test]
    fn a_sum_over_another_table_or_a_read_of_the_view_is_not_told() {
        assert!(hand("SELECT sum(amount) FROM lines", &sales()).is_empty());
        assert!(hand("SELECT sum(amount) FROM sales", &sales()).is_empty());
        let mut private = sales();
        Arc::get_mut(private.get_mut("sales").unwrap()).unwrap().private.insert("revenue".into());
        assert!(hand("SELECT sum(amount) FROM orders", &private).is_empty(), "a private measure is not offered");
    }

    /// 12-06 audit M11: a query the view can't answer by its dimensions is not told (it groups by, or filters on, a column
    /// the view hasn't as a dimension), nor a CTE named as the table; a position, an item outside the aggregates and a WHERE
    /// each say a column the query reads.
    #[test]
    fn a_query_the_view_cannot_answer_is_not_told() {
        assert!(hand("SELECT status, count(*) FROM orders GROUP BY status", &sales()).is_empty(), "status is no dimension of sales");
        assert!(hand("SELECT sum(amount) FROM orders WHERE status = 'paid'", &sales()).is_empty(), "nor a filter on it");
        assert!(hand("SELECT status, sum(amount) FROM orders GROUP BY 1", &sales()).is_empty(), "a position is its item");
        assert_eq!(hand("SELECT sum(amount) FROM orders WHERE region = 'eu'", &sales()).len(), 1, "region is a dimension");
        assert_eq!(hand("SELECT o.region, sum(amount) AS s FROM orders o GROUP BY ALL", &sales()).len(), 1);
        let ctes = BTreeSet::from(["orders".to_string()]);
        assert!(hand_measures(&select("SELECT sum(amount) FROM orders"), &sales(), &ctes).is_empty(), "a CTE named orders");
    }

    /// The checks read a query, and the query an INSERT or a CREATE TABLE … AS runs (12-06 audit M11); a CTE's name is
    /// gathered before the SELECTs that read it.
    #[test]
    fn an_insert_and_a_create_table_as_are_checked_and_ctes_are_seen() {
        let parse = |sql: &str| Parser::parse_sql(&GenericDialect {}, sql).expect("parses").pop().expect("a statement");
        assert!(checked(&parse("SELECT 1")));
        assert!(checked(&parse("INSERT INTO t SELECT sum(amount) FROM orders")));
        assert!(checked(&parse("CREATE TABLE t AS SELECT sum(amount) FROM orders")));
        assert!(!checked(&parse("CREATE TABLE t (a INT)")));
        let views = sales();
        let mut seen = Seen { views: &views, found: vec![], tables: BTreeSet::new(), joins: false, counts: false, ctes: BTreeSet::new() };
        let stmt = parse("WITH orders AS (SELECT 1 AS amount) INSERT INTO t SELECT sum(amount) FROM orders");
        let _ = crate::walk::visit(&stmt, &mut seen);
        assert!(seen.found.is_empty(), "{:?}", seen.found);
        let mut seen = Seen { views: &views, found: vec![], tables: BTreeSet::new(), joins: false, counts: false, ctes: BTreeSet::new() };
        let _ = crate::walk::visit(&parse("CREATE TABLE t AS SELECT region, sum(amount) FROM orders GROUP BY region"), &mut seen);
        assert_eq!(seen.found.len(), 1, "{:?}", seen.found);
    }

    /// A session on a branch (an agent's, `bot_agent`) has its names written in full by its path: each check reads them
    /// there, and tells them by the names the query wrote.
    #[test]
    fn names_a_session_path_writes_in_full_are_told_as_written() {
        let theirs = sales()["sales"].clone();
        let mut views = sales();
        views.insert("bot_agent.sales".into(), theirs.clone());
        views.insert("bot_agent.public.sales".into(), theirs);
        let found = hand("SELECT sum(amount) FROM bot_agent.public.orders", &views);
        assert_eq!(found, vec!["sum(amount) over orders is the measure revenue of sales: SELECT MEASURE(revenue) … FROM sales".to_string()], "one view, told once");
        assert!(hand("SELECT sum(amount) FROM bot_agent.public.sales", &views).is_empty(), "a read of the branch's view");
    }

    /// The front reads a text for the checks only where it could find something: a JOIN (or a comma join) beside a
    /// counting aggregate, or a counting aggregate over a table a view with measures reads alone.
    #[test]
    fn the_front_reads_a_text_only_where_a_check_may_find_something() {
        assert!(joins("SELECT sum(o.amount) FROM orders o JOIN lines l ON l.order_id = o.id"));
        assert!(joins("select COUNT(l.id) from orders o, lines l where l.order_id = o.id"));
        assert!(!joins("SELECT max(o.amount) FROM orders o JOIN lines l ON l.order_id = o.id"), "no counting aggregate");
        assert!(!joins("SELECT sum(amount) FROM orders"), "no join");
        assert!(!joins("SELECT sum(amount), 'a, b' FROM orders"), "a comma in the select list");
        assert!(hand_wanted("SELECT region, sum(amount) FROM orders GROUP BY region", &sales()));
        assert!(!hand_wanted("SELECT sum(qty) FROM lines", &sales()), "a table no measure view reads alone");
        assert!(!hand_wanted("SELECT amount FROM orders", &sales()), "no aggregate");
        assert!(!hand_wanted("SELECT sum(amount) FROM orders", &HashMap::new()), "no measure views");
    }
}
