//! LATERAL over a function's rows, in one pass. Postgres writes `FROM t, unnest(t.xs) AS u(x)`,
//! `CROSS JOIN LATERAL generate_series(1, t.n) AS g` and `LEFT JOIN LATERAL unnest(t.xs) AS u(x) ON
//! true`. DataFusion plans each as a join whose right side reads the left side's columns, but its
//! physical planner can't run an outer reference. `Lateral` (an analyzer rule) rewrites such a join
//! into one plan: each row of the left side is passed through the function's rows made from it.
//! `functions` writes the FROM items DataFusion can't plan with a column in them (`generate_series(1,
//! t.n)` takes literals only) as the LATERAL subqueries it can.
//!
//! A LATERAL of one row computed from the left row (`CROSS JOIN LATERAL (SELECT t.n * 10 AS v) r`, Postgres's way to name
//! a computed column once) runs the same way, as a projection of each left row. DuckDB reads a subquery in a FROM that
//! reads an earlier item of it as LATERAL without the word (`FROM t, (SELECT t.n * 10 AS v) r`): `implicit`.
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{plan_err, Column, DFSchema, NullHandling, Result, ScalarValue, UnnestOptions};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, Filter, Join, JoinType, LogicalPlan, Projection, SubqueryAlias, Unnest};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use datafusion::sql::sqlparser::ast::{self, FunctionArg, FunctionArgExpr, Statement, Visitor, VisitorMut};
use std::ops::ControlFlow;
use std::sync::Arc;

/// What a left-side column is called inside a rewritten join: its position in the left side.
fn left_name(i: usize) -> String { format!("__lateral_l{i}") }

/// The left side's columns passed through a function's rows, under their positions' names.
fn passed(left: usize) -> impl Iterator<Item = Expr> { (0..left).map(|i| Expr::Column(Column::from_name(left_name(i)))) }

/// The analyzer rule. Runs before type coercion, so the rewritten plan is typed like the planner's
/// own (and invariant 295's optimizer-off answers, which the analyzer always runs, see it too).
#[derive(Debug)]
pub struct Lateral;

impl Looks for Lateral {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool { matches!(step, LogicalPlan::Join(j) if takes(j)) }
}

impl AnalyzerRule for Lateral {
    fn name(&self) -> &str { "pondra_lateral" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // (most plans have no lateral of this rule's: they are handed back as they came, never rebuilt)
        if !crate::optimize::any_step(&plan, &mut |p| self.looks(p, config)) {
            return Ok(plan);
        }
        crate::optimize::plans_told(plan, &mut |plan| match plan {
            LogicalPlan::Join(j) if takes(&j) => Ok(Transformed::yes(join(j)?)),
            plan => Ok(Transformed::no(plan)), // (every other lateral is `correlated`'s, or DataFusion's)
        })
        .data()
    }
}

/// Whether a join is a lateral over a function's rows, or a lateral of one row computed from the left row's columns, that
/// one pass over the left rows gives: a LEFT one only where that pass pads it (Postgres keeps each left row with NULLs when
/// its list is empty or its row filtered out).
fn takes(j: &Join) -> bool {
    let mut chain = vec![];
    if crate::pushed::lateral(&j.right).is_none() || !j.on.is_empty() || !matches!(j.join_type, JoinType::Inner | JoinType::Left) || !chain_of(&j.right, &mut chain) {
        return false;
    }
    let left = j.left.schema();
    let (mut outer, mut nested) = (vec![], false);
    for e in chain.iter().flat_map(|p| p.expressions()) {
        nested |= crate::optimize::any_in(&e, &mut |e| crate::pushed::subquery(e).is_some());
        let _ = crate::optimize::expr_seen(&e, &mut |e| {
            if let Expr::OuterReferenceColumn(_, c) = e {
                outer.push(c.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    if nested || outer.is_empty() || outer.iter().any(|c| left.index_of_column(c).is_err()) {
        return false;
    }
    if chain.iter().any(|p| matches!(p, LogicalPlan::Unnest(_))) {
        return j.join_type == JoinType::Inner || padded(j) && one_unnest(&chain);
    }
    // (one row made from each left row, `LATERAL (SELECT t.n * 10 AS v)`: DataFusion decorrelates one that reads the left
    // side only in its WHERE, as before, and can't run one that computes from it, which this rule runs as a projection of
    // each left row. A LEFT one keeps each left row only when nothing filters its one row: ON true, no WHERE)
    chain.iter().any(|p| matches!(p, LogicalPlan::Projection(p) if p.expr.iter().any(reads_outer)))
        && (j.join_type == JoinType::Inner || padded(j) && !chain.iter().any(|p| matches!(p, LogicalPlan::Filter(_))))
}

/// Whether an expression reads a column of the outer query.
fn reads_outer(e: &Expr) -> bool { crate::optimize::any_in(e, &mut |e| matches!(e, Expr::OuterReferenceColumn(..))) }

/// The nodes of a function's rows, top first: wrappers, projections, unnests and filters, down to the
/// one row they start from. False for anything else (a scan, a join, an aggregate, a limit).
fn chain_of<'a>(plan: &'a LogicalPlan, nodes: &mut Vec<&'a LogicalPlan>) -> bool {
    nodes.push(plan);
    match plan {
        LogicalPlan::EmptyRelation(e) => e.produce_one_row,
        LogicalPlan::Projection(p) => chain_of(&p.input, nodes),
        LogicalPlan::Unnest(u) => chain_of(&u.input, nodes),
        LogicalPlan::Filter(f) => chain_of(&f.input, nodes),
        LogicalPlan::SubqueryAlias(a) => chain_of(&a.input, nodes),
        LogicalPlan::Subquery(s) => chain_of(&s.subquery, nodes),
        _ => false,
    }
}

/// `ON true`, or no condition: a LEFT JOIN LATERAL that keeps each left row.
fn padded(j: &Join) -> bool {
    match &j.filter {
        None => true,
        Some(f) => matches!(f, Expr::Literal(ScalarValue::Boolean(Some(true)), _)),
    }
}

/// One unnest, no filter, and every output of the right side NULL on a padded row: each projection above the
/// unnest reads only the unnest's own columns, through `nulls_with`. A column of the left side, a constant or any
/// other expression would need a row of its own when the list is empty.
fn one_unnest(chain: &[&LogicalPlan]) -> bool {
    let at: Vec<usize> = chain.iter().enumerate().filter(|(_, p)| matches!(p, LogicalPlan::Unnest(_))).map(|(i, _)| i).collect();
    if at.len() != 1 || chain.iter().any(|p| matches!(p, LogicalPlan::Filter(_))) {
        return false;
    }
    let LogicalPlan::Unnest(u) = chain[at[0]] else { return false };
    let exec: Vec<usize> = u.exec_columns.iter().filter_map(|c| u.input.schema().index_of_column(c).ok()).collect();
    let mut padded: Vec<String> = u.schema.iter().enumerate().filter(|(i, _)| exec.contains(&u.dependency_indices[*i])).map(|(_, (_, f))| f.name().clone()).collect();
    let mut above = false;
    // (the chain is top first: the projections over the unnest are read from it up, each naming what the next reads)
    for p in chain[..at[0]].iter().rev() {
        if let LogicalPlan::Projection(p) = p {
            if !p.expr.iter().all(|e| nulls_with(e, &padded)) {
                return false;
            }
            padded = p.schema.fields().iter().map(|f| f.name().clone()).collect();
            above = true;
        }
    }
    above
}

/// The functions that answer NULL for a NULL first argument when the others are constants: a struct's field, the
/// JSON marks of a set function's values (`pg_json_make.rs`), and the JSON operators (`->`, `#>`, `#>>`, and a jsonb's
/// element and subscript are `pg_json.rs`'s; `->>` on any other type is datafusion-functions-json's).
const STRICT: [&str; 13] = ["get_field", "pondra_as_json", "pondra_as_jsonb", "json_object_field", "json_as_text", "pondra_json_path", "pondra_json_path_text", "pondra_json_at", "pondra_json_at_text", "pondra_json_value", "jsonb_array_element", "jsonb_array_element_text", "pondra_jsonb_subscript"];

/// Whether `e` is NULL whenever the columns named `padded` are: one of them, a cast of such an expression, or a
/// `STRICT` call whose first argument is such and whose others are constants.
fn nulls_with(e: &Expr, padded: &[String]) -> bool {
    match e {
        Expr::Alias(a) => nulls_with(&a.expr, padded),
        Expr::Column(c) => padded.contains(&c.name),
        Expr::Cast(c) => nulls_with(&c.expr, padded),
        Expr::TryCast(c) => nulls_with(&c.expr, padded),
        Expr::ScalarFunction(f) => {
            STRICT.contains(&f.name()) && f.args.first().is_some_and(|a| nulls_with(a, padded)) && f.args[1..].iter().all(constant)
        }
        _ => false,
    }
}

/// A literal, or a cast of one (type coercion casts a key's literal).
fn constant(e: &Expr) -> bool {
    match e {
        Expr::Literal(..) => true,
        Expr::Cast(c) => constant(&c.expr),
        Expr::TryCast(c) => constant(&c.expr),
        Expr::Alias(a) => constant(&a.expr),
        // (a bound value, a `$name` or a procedure's argument, is written `arrow_cast('k', 'Utf8')`: routines::exact)
        Expr::ScalarFunction(f) if f.name() == "arrow_cast" => f.args.iter().all(constant),
        _ => false,
    }
}

/// The join as one plan: the left side's rows, each with the function's rows made from it. The left
/// side is renamed to position names at the bottom (`__lateral_l{i}`, unqualified), passed through the
/// chain, and the join's own columns are picked out at the top under their qualifiers and names.
fn join(j: Join) -> Result<LogicalPlan> {
    let left = j.left.schema().clone();
    let bottom = LogicalPlan::Projection(Projection::try_new(
        left.iter().enumerate().map(|(i, (q, f))| Expr::Column(Column::new(q.cloned(), f.name())).alias(left_name(i))).collect(),
        j.left.clone(),
    )?);
    // (a function's rows that are NULL or empty make no row of a CROSS join, one NULL row of a LEFT one)
    let nulls = if j.join_type == JoinType::Left { NullHandling::PreserveAndExpandEmpty } else { NullHandling::Drop };
    let right = rebuild(&j.right, &bottom, &left, nulls)?;
    let mut top: Vec<Expr> = left.iter().enumerate().map(|(i, (q, f))| Expr::Column(Column::from_name(left_name(i))).alias_qualified(q.cloned(), f.name())).collect();
    // The function's columns go up as they are: aliased to their own names, DataFusion's leaf pushdown (`e.value ->> 'k'`,
    // a struct's field) took the alias for a computed column, added the column beside it and failed on the duplicate.
    top.extend(j.right.schema().iter().map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name()))));
    let plan = LogicalPlan::Projection(Projection::try_new(top, Arc::new(right))?);
    Ok(match j.filter {
        Some(f) if j.join_type == JoinType::Inner => LogicalPlan::Filter(Filter::try_new(f, Arc::new(plan))?),
        _ => plan,
    })
}

/// The chain's nodes rebuilt over `bottom`: each keeps its names, and reads the left side's columns
/// from their position names (`left` says which column each outer reference is).
fn rebuild(plan: &LogicalPlan, bottom: &LogicalPlan, left: &DFSchema, nulls: NullHandling) -> Result<LogicalPlan> {
    Ok(match plan {
        LogicalPlan::EmptyRelation(_) => bottom.clone(),
        LogicalPlan::Projection(p) => {
            let input = rebuild(&p.input, bottom, left, nulls)?;
            let names = NamePreserver::new(plan); // (a column keeps the name its expression gave it)
            let mut exprs = p.expr.iter().map(|e| -> Result<Expr> { Ok(names.save(e).restore(unouter(e.clone(), left)?)) }).collect::<Result<Vec<_>>>()?;
            exprs.extend(passed(left.fields().len()));
            LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(input))?)
        }
        LogicalPlan::Filter(f) => {
            let input = rebuild(&f.input, bottom, left, nulls)?;
            LogicalPlan::Filter(Filter::try_new(unouter(f.predicate.clone(), left)?, Arc::new(input))?)
        }
        LogicalPlan::Unnest(u) => {
            let input = rebuild(&u.input, bottom, left, nulls)?;
            // (its list columns and dependencies are worked out again from the new input)
            let options = UnnestOptions { null_handling: nulls, recursions: u.options.recursions.clone() };
            LogicalPlan::Unnest(Unnest::try_new(Arc::new(input), u.exec_columns.clone(), options)?)
        }
        LogicalPlan::SubqueryAlias(a) => {
            let input = rebuild(&a.input, bottom, left, nulls)?;
            LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(input), a.alias.clone())?)
        }
        // (the wrapper goes: DataFusion's physical planner refuses an undecorrelated Subquery, and the
        // rewritten join reads the left side's columns directly, so nothing is correlated any more)
        LogicalPlan::Subquery(s) => rebuild(&s.subquery, bottom, left, nulls)?,
        _ => return plan_err!("LATERAL: a node of a function's rows that chain_of doesn't know"),
    })
}

/// An expression with each outer reference to the left side read from its position's column.
fn unouter(e: Expr, left: &DFSchema) -> Result<Expr> {
    crate::optimize::expr_up(e, &mut |e| match e {
        Expr::OuterReferenceColumn(_, c) => {
            let i = left.index_of_column(&c)?;
            Ok(Transformed::yes(Expr::Column(Column::from_name(left_name(i)))))
        }
        e => Ok(Transformed::no(e)),
    })
    .data()
}

/// The set functions a FROM item may call with a column (`generate_series(1, t.n)`, `range`, and
/// `unnest(t.xs)`, which takes its one argument).
pub(crate) const SET_FUNCTIONS: &[&str] = &["generate_series", "range", "unnest"];

/// Writes the FROM items DataFusion can't plan with a column in them as LATERAL subqueries it can:
/// `FROM t, generate_series(1, t.n) AS g` becomes `LATERAL (SELECT unnest(generate_series(1, t.n)) AS
/// "g") AS "g"`, and `unnest(t.xs) AS u(x)` becomes `LATERAL (SELECT unnest(t.xs) AS "x") AS "u"`. The
/// name of the column is as Postgres names it: the alias's column, else the alias's name, else the
/// function's. Whether anything changed. (A function with constant arguments stays DataFusion's, unless it is
/// `WITH ORDINALITY`: then it is a derived table of its own, with the positions beside its elements.)
pub fn functions(stmt: &mut Statement) -> anyhow::Result<bool> {
    struct Functions {
        changed: bool,
        failed: Option<anyhow::Error>,
        /// The FROM items' names of the selects this one is inside, outermost first.
        enclosing: Vec<Vec<String>>,
    }
    impl VisitorMut for Functions {
        type Break = ();

        fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
            self.changed |= implicit(s, &self.enclosing);
            self.enclosing.push(from_names(s));
            ControlFlow::Continue(())
        }

        fn post_visit_select(&mut self, _: &mut ast::Select) -> ControlFlow<()> {
            self.enclosing.pop();
            ControlFlow::Continue(())
        }

        fn pre_visit_table_factor(&mut self, f: &mut ast::TableFactor) -> ControlFlow<()> {
            match written(f) {
                Ok(Some(lateral)) => {
                    *f = lateral;
                    self.changed = true;
                }
                Ok(None) => {}
                Err(e) => {
                    self.failed = Some(e);
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut f = Functions { changed: false, failed: None, enclosing: vec![] };
    let _ = crate::walk::visit_mut(stmt, &mut f);
    match f.failed {
        Some(e) => Err(e),
        None => Ok(f.changed),
    }
}

/// The names a select's FROM gives its items, the joins' too: the qualifiers its columns may be read by.
fn from_names(s: &ast::Select) -> Vec<String> {
    s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).flat_map(names).collect()
}

/// The front's look for DuckDB's implicit LATERAL: a subquery in a FROM after another item, `, (SELECT` or `JOIN (SELECT`.
pub(crate) fn implicit_pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "lateral.implicit", order: 81, words: vec![], marks: vec![&[",", "(", "select"], &["join", "(", "select"]], literals: false, run: crate::passes::Run::Wants(after_an_item) }
}

fn after_an_item(sql: &str) -> bool {
    static AFTER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)(?:,|\bjoin)\s*\(\s*select\b").expect("a regex"));
    AFTER.is_match(sql)
}

/// DuckDB's implicit LATERAL: a subquery in a FROM that reads an earlier item of that FROM by its name (`FROM t, (SELECT
/// t.n * 10 AS v) r`), which Postgres refuses unless it is written LATERAL, is one. Only a name that no select it is inside
/// (`enclosing`) has and the subquery doesn't make: Postgres reads such a name as the enclosing select's (a subquery that
/// isn't LATERAL doesn't see its FROM's other items), and so does Pondra. A subquery with no FROM reads an earlier item's
/// column by its bare name too (`(SELECT n * 10 AS v)`), in a select inside no other, where nothing else could have it. Not
/// the side a RIGHT or a FULL JOIN keeps every row of, which reads no other item in any database: a name there is a unit
/// (`date_diff(a, b, DAY)`) or a field. Whether any was.
fn implicit(s: &mut ast::Select, enclosing: &[Vec<String>]) -> bool {
    let mut earlier: Vec<String> = vec![];
    let mut changed = false;
    for t in &mut s.from {
        for (f, kept) in std::iter::once((&mut t.relation, false)).chain(t.joins.iter_mut().map(|j| (&mut j.relation, keeps(&j.join_operator)))) {
            if let (ast::TableFactor::Derived { lateral: lateral @ false, subquery, .. }, false) = (&mut *f, kept) {
                let reads = |q: &String| earlier.contains(q) && !enclosing.iter().flatten().any(|n| n == q);
                if !earlier.is_empty() && (free_names(subquery).iter().any(reads) || (enclosing.is_empty() && bare(subquery))) {
                    *lateral = true;
                    changed = true;
                }
            }
            earlier.extend(names(f));
        }
    }
    changed
}

/// Whether a join keeps every row of its right side.
fn keeps(j: &ast::JoinOperator) -> bool {
    use ast::JoinOperator as J;
    matches!(j, J::Right(_) | J::RightOuter(_) | J::RightSemi(_) | J::RightAnti(_) | J::FullOuter(_))
}

/// The names a FROM item gives its columns: its alias, else its table's name; a join in parentheses, each of its items'.
fn names(f: &ast::TableFactor) -> Vec<String> {
    use ast::TableFactor as F;
    match f {
        F::NestedJoin { table_with_joins: t, alias: None } => std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)).flat_map(names).collect(),
        F::Table { alias: None, name, .. } => last(name).map(|n| crate::text::ident(&n)).into_iter().collect(),
        F::Table { alias: Some(a), .. } | F::Derived { alias: Some(a), .. } | F::Function { alias: Some(a), .. } | F::UNNEST { alias: Some(a), .. } | F::NestedJoin { alias: Some(a), .. } => vec![crate::text::ident(&a.name)],
        _ => vec![],
    }
}

/// The qualifiers a query reads columns by (`t` of `t.n`) that it doesn't name itself, in a FROM or a WITH of its own.
fn free_names(q: &ast::Query) -> Vec<String> {
    struct Names {
        read: Vec<String>,
        made: Vec<String>,
    }
    impl Visitor for Names {
        type Break = ();

        fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
            self.made.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| crate::text::ident(&c.alias.name)));
            ControlFlow::Continue(())
        }

        fn pre_visit_table_factor(&mut self, f: &ast::TableFactor) -> ControlFlow<()> {
            self.made.extend(names(f));
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
            if let ast::Expr::CompoundIdentifier(parts) = e {
                if let [first, _, ..] = parts.as_slice() {
                    self.read.push(crate::text::ident(first));
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut n = Names { read: vec![], made: vec![] };
    let _ = crate::walk::visit(q, &mut n);
    n.read.retain(|r| !n.made.contains(r));
    n.read
}

/// Whether a query is a SELECT with no FROM that reads a column by a bare name, outside a subquery of its own.
fn bare(q: &ast::Query) -> bool {
    let ast::SetExpr::Select(s) = q.body.as_ref() else { return false };
    let items = s.projection.iter().filter_map(|i| match i {
        ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    });
    s.from.is_empty() && items.chain(&s.selection).any(reads_column)
}

/// A FROM item that calls one of the set functions, as written.
struct Call {
    name: ast::Ident,
    args: Vec<ast::Expr>,
    alias: Option<ast::TableAlias>,
    ordinality: bool,
}

fn call_of(f: &ast::TableFactor) -> Option<Call> {
    let (name, args, alias, ordinality) = match f {
        ast::TableFactor::Table { name, args: Some(args), alias, with_ordinality, .. } => (last(name)?, plain(&args.args)?, alias, *with_ordinality),
        ast::TableFactor::Function { name, args, alias, with_ordinality, .. } => (last(name)?, plain(args)?, alias, *with_ordinality),
        ast::TableFactor::UNNEST { array_exprs, alias, with_ordinality, .. } => (ast::Ident::new("unnest"), array_exprs.clone(), alias, *with_ordinality),
        _ => return None,
    };
    Some(Call { name, args, alias: alias.clone(), ordinality })
}

/// What the lists of a FROM's functions are named by in the SELECT that computes them (`__list1`): such an item is a list whatever
/// makes it, so `series_rows` makes no rows of its `generate_series`.
pub(crate) const LIST: &str = "__list";

/// The hint of a SELECT that a call became whose alias names its column (`unnest(l) AS u(x)`): `u` alone is the value in Postgres, not a
/// row of an `x` (`whole_rows`).
pub(crate) const VALUE: &str = " a value a row ";

/// Each element's position in its list, from 1 (`WITH ORDINALITY`): a second unnest zipped beside the list's own, over `generate_series` since `range` types the count DECIMAL.
pub fn positions(list: &str) -> String { numbered(&format!("array_length({list})")) }

/// The positions 1 to `len` (an expression of a count), one a row, zipped beside the lists' own unnests.
fn numbered(len: &str) -> String { format!("unnest(generate_series(1, CAST({len} AS BIGINT)))") }

/// The derived table a FROM item becomes, when it's one of the set functions: a LATERAL one when it reads a column, and
/// one of its own under `WITH ORDINALITY` (which numbers each row's position in the call's list), `unnest` of several lists
/// too (`unnest(a, b) WITH ORDINALITY AS u(x, y, n)`), zipped as Postgres zips them: a row for each position of the
/// longest list, a shorter one's NULL past its end. A call this doesn't take is refused by name under `WITH ORDINALITY`
/// (DataFusion would drop the flag); otherwise `None`, DataFusion's.
fn written(f: &ast::TableFactor) -> anyhow::Result<Option<ast::TableFactor>> {
    let Some(call) = call_of(f) else { return Ok(None) };
    let lower = call.name.value.to_lowercase();
    // (the lists the rows are made of: each of unnest's arguments, or a set function's one call)
    let reads = call.args.iter().any(reads_column);
    let lists: Vec<ast::Expr> = match lower.as_str() {
        "unnest" => call.args,
        _ if SET_FUNCTIONS.contains(&lower.as_str()) => vec![crate::text::function(&lower, call.args)],
        _ => vec![],
    };
    // (DataFusion's own UNNEST names each column by its list's text, which no `FROM unnest(ARRAY[1, 2]) AS x` reads, and refuses
    // two lists of one text: `unnest($1::int[], $2::int[])` of the same values, or of two empty lists)
    if lists.is_empty() || !(call.ordinality || lower == "unnest" || (reads && lists.len() == 1)) {
        if call.ordinality {
            return Err(crate::codes::coded("0A000", format!("WITH ORDINALITY over {}(…) is not supported yet: write the function's rows in a subquery, and number them with ROW_NUMBER() OVER ()", call.name)));
        }
        return Ok(None);
    }
    // Each list's column is named as Postgres names it: the alias's column, else for one list the alias's name or the
    // function's, for several the function's, the others after the first with their place (`unnest_2`), where Postgres
    // would name them alike.
    let n = lists.len();
    let named = |i: usize| call.alias.as_ref().and_then(|a| a.columns.get(i)).map(|c| c.name.clone());
    let base = match &call.alias {
        Some(a) if n == 1 => a.name.clone(),
        _ => call.name.clone(),
    };
    let col = |i: usize| named(i).unwrap_or_else(|| if i == 0 { base.clone() } else { ast::Ident::new(format!("{}_{}", base.value, i + 1)) });
    let width = n + usize::from(call.ordinality);
    if let Some(a) = call.alias.as_ref().filter(|a| a.columns.len() > width) {
        return Err(crate::codes::coded("42P10", format!("table {} has {width} columns available but {} columns specified", ast::Ident::with_quote('"', &a.name.value), a.columns.len())));
    }
    let given = |i: usize| format!("__given{i}"); // (each list is put in as it is: a long one isn't written and read again)
    let body = if n == 1 && !call.ordinality {
        let hint = if col(0) == base { String::new() } else { format!("/*+{VALUE}*/ ") };
        format!("SELECT {hint}unnest({}) AS {}", given(0), col(0))
    } else {
        // The lists are computed once, in the FROM of the body, so the elements and their positions come from the same
        // lists; DataFusion zips the unnests of one SELECT as Postgres zips unnest's lists.
        let l = |i: usize| format!("{LIST}{}", i + 1);
        let mut items: Vec<String> = (0..n).map(|i| format!("unnest({}) AS {}", l(i), col(i))).collect();
        if call.ordinality {
            let ord = named(n).unwrap_or_else(|| ast::Ident::new("ordinality"));
            let at = match n {
                1 => positions(&l(0)),
                _ => numbered(&format!("greatest({})", (0..n).map(|i| format!("array_length({})", l(i))).collect::<Vec<_>>().join(", "))),
            };
            items.push(format!("{at} AS {ord}"));
        }
        format!("SELECT {} FROM (SELECT {}) AS __l", items.join(", "), (0..n).map(|i| format!("{} AS {}", given(i), l(i))).collect::<Vec<_>>().join(", "))
    };
    let alias = match call.alias {
        Some(a) => ast::TableAlias { explicit: a.explicit, name: a.name, columns: vec![], at: None },
        None => ast::TableAlias { explicit: false, name: call.name.clone(), columns: vec![], at: None },
    };
    let mut subquery = crate::parsed::query(&body)?;
    let mut lists: Vec<Option<ast::Expr>> = lists.into_iter().map(Some).collect();
    let _ = crate::walk::visit_expressions_mut(&mut subquery, |e| {
        if let ast::Expr::Identifier(name) = e {
            if let Some(list) = name.value.strip_prefix("__given").and_then(|i| lists.get_mut(i.parse::<usize>().ok()?)?.take()) {
                *e = list;
            }
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(Some(ast::TableFactor::Derived { lateral: reads, subquery, alias: Some(alias), sample: None }))
}

fn last(name: &ast::ObjectName) -> Option<ast::Ident> { name.0.last().and_then(|p| p.as_ident()).cloned() }

/// The arguments, if each is a plain expression (not a name or a `*`).
fn plain(args: &[FunctionArg]) -> Option<Vec<ast::Expr>> {
    args.iter().map(|a| match a {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
        _ => None,
    }).collect()
}

/// Whether an argument reads a column: an identifier outside a subquery of its own.
fn reads_column(e: &ast::Expr) -> bool {
    struct Columns {
        depth: usize,
        found: bool,
    }
    impl Visitor for Columns {
        type Break = ();

        fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
            self.depth += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
            if self.depth == 0 && matches!(e, ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)) {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut c = Columns { depth: 0, found: false };
    let _ = crate::walk::visit(e, &mut c);
    c.found
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion::sql::parser::DFParser;

    /// A session the way Pondra makes one (`store`'s, with `optimize`'s rules), and `t`: id, xs, n
    /// (a list, NULL, and an empty one; n 2, 1, 3).
    async fn session() -> Result<SessionContext> {
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new()))
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_relation_planners(vec![Arc::new(crate::true_keys::Relations)])
            .build();
        let ctx = SessionContext::new_with_state(state);
        let t = ctx.sql("SELECT * FROM (VALUES (1, make_array(1, 2, 3), 2), (2, CAST(NULL AS INT[]), 1), (3, CAST(make_array() AS INT[]), 3)) AS t(id, xs, n)").await?;
        ctx.register_table("t", t.into_view())?;
        Ok(ctx)
    }

    /// The answer of one statement, with its functions written as the door would write them.
    async fn run(ctx: &SessionContext, sql: &str) -> anyhow::Result<Vec<String>> {
        let mut stmt = DFParser::parse_sql(sql)?.pop_front().expect("a statement");
        if let datafusion::sql::parser::Statement::Statement(s) = &mut stmt {
            functions(s)?;
        }
        let plan = ctx.state().statement_to_plan(stmt).await?;
        let df = ctx.execute_logical_plan(plan).await?;
        let mut rows = vec![];
        for b in df.collect().await? {
            for r in 0..b.num_rows() {
                let row: Vec<String> = b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, r).unwrap_or_default()).collect();
                rows.push(row.join(","));
            }
        }
        rows.sort();
        Ok(rows)
    }

    fn rows(xs: &[&str]) -> Vec<String> { xs.iter().map(|s| s.to_string()).collect() }

    /// A field read, which DataFusion moves toward the scans, over either side of a lateral plans and answers.
    #[tokio::test]
    async fn a_field_read_over_either_side_answers() {
        let ctx = session().await.expect("a session");
        let sql = "SELECT get_field(s.r, 'a') AS a, get_field(u.x, 'b') AS b FROM (SELECT named_struct('a', 1) AS r, \
                   make_array(named_struct('b', 2), named_struct('b', 3)) AS xs) s, unnest(s.xs) AS u(x)";
        assert_eq!(run(&ctx, sql).await.expect("a field of each side"), rows(&["1,2", "1,3"]));
    }

    #[tokio::test]
    async fn implicit_and_explicit_unnest_are_one_pass() {
        let ctx = session().await.expect("a session");
        let want = rows(&["1,1", "1,2", "1,3"]);
        assert_eq!(run(&ctx, "SELECT t.id, u.x FROM t, unnest(t.xs) AS u(x)").await.expect("the implicit form"), want);
        assert_eq!(run(&ctx, "SELECT t.id, u.x FROM t CROSS JOIN LATERAL unnest(t.xs) AS u(x)").await.expect("the explicit form"), want);
    }

    #[tokio::test]
    async fn generate_series_takes_a_column() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT t.id, g FROM t, generate_series(1, t.n) AS g").await.expect("generate_series");
        assert_eq!(got, rows(&["1,1", "1,2", "2,1", "3,1", "3,2", "3,3"]));
    }

    #[tokio::test]
    async fn left_keeps_each_row_once_padded() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT t.id, u.x FROM t LEFT JOIN LATERAL unnest(t.xs) AS u(x) ON true").await.expect("LEFT ON true");
        assert_eq!(got, rows(&["1,1", "1,2", "1,3", "2,", "3,"]));
    }

    #[tokio::test]
    async fn chained_laterals() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT t.id, u.x, v.y FROM t, LATERAL (SELECT unnest(t.xs) AS x) u, LATERAL (SELECT unnest(generate_series(1, u.x)) AS y) v").await.expect("chained");
        assert_eq!(got, rows(&["1,1,1", "1,2,1", "1,2,2", "1,3,1", "1,3,2", "1,3,3"]));
    }

    #[tokio::test]
    async fn a_lateral_the_rule_leaves_plans_as_before() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT t.id, s.m FROM t, LATERAL (SELECT max(v) AS m FROM (SELECT 1 AS v) w WHERE w.v = t.n) s").await.expect("an aggregate lateral");
        assert_eq!(got, rows(&["1,", "2,1", "3,"]));
    }

    /// What one pass can't pad (an ON of its own, a constant, arithmetic, a column of the left side) is `correlated`'s.
    #[tokio::test]
    async fn left_keeps_each_row_whatever_its_outputs() {
        let ctx = session().await.expect("a session");
        for (sql, want) in [
            ("SELECT t.id, u.x FROM t LEFT JOIN LATERAL unnest(t.xs) AS u(x) ON u.x > 1", &["1,2", "1,3", "2,", "3,"][..]),
            ("SELECT t.id, s.one FROM t LEFT JOIN LATERAL (SELECT 1 AS one FROM unnest(t.xs) AS u(x)) s ON true", &["1,1", "1,1", "1,1", "2,", "3,"]),
            ("SELECT t.id, s.y FROM t LEFT JOIN LATERAL (SELECT u.x + 1 AS y FROM unnest(t.xs) AS u(x)) s ON true", &["1,2", "1,3", "1,4", "2,", "3,"]),
            ("SELECT t.id, s.m, s.x FROM t LEFT JOIN LATERAL (SELECT t.n AS m, u.x FROM unnest(t.xs) AS u(x)) s ON true", &["1,2,1", "1,2,2", "1,2,3", "2,,", "3,,"]),
            ("SELECT t.id, r.v FROM t LEFT JOIN LATERAL (SELECT t.n AS v WHERE t.n > 1) r ON true", &["1,2", "2,", "3,3"]),
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), rows(want), "{sql}");
        }
    }

    /// A cast of the rows is NULL with them: a row of its own for each element, and NULL for a NULL or empty list.
    #[tokio::test]
    async fn left_pads_a_cast_of_its_rows() {
        let ctx = session().await.expect("a session");
        let sql = "SELECT t.id, s.y FROM t LEFT JOIN LATERAL (SELECT CAST(u.x AS VARCHAR) AS y FROM unnest(t.xs) AS u(x)) s ON true";
        assert_eq!(run(&ctx, sql).await.expect("a cast of the rows"), rows(&["1,1", "1,2", "1,3", "2,", "3,"]));
    }

    /// A field of a struct is NULL when the struct is, so a padded row keeps its left row with NULL there.
    #[tokio::test]
    async fn left_pads_a_field_of_its_rows() {
        let ctx = session().await.expect("a session");
        let sql = "SELECT t.id, s.a FROM t LEFT JOIN LATERAL (SELECT get_field(u.r, 'a') AS a FROM unnest(CASE WHEN t.id = 1 THEN make_array(named_struct('a', 7)) END) AS u(r)) s ON true";
        assert_eq!(run(&ctx, sql).await.expect("a field of the rows"), rows(&["1,7", "2,", "3,"]));
    }

    /// One row computed from each left row, with the word or without it (DuckDB's), its columns by a bare name too: a
    /// projection of each left row, under its WHERE and the join's ON; chained; a LEFT one ON true keeps each row.
    #[tokio::test]
    async fn a_row_computed_from_the_left_row_is_a_projection_of_it() {
        let ctx = session().await.expect("a session");
        let tens = rows(&["1,20", "2,10", "3,30"]);
        for sql in [
            "SELECT t.id, r.v FROM t CROSS JOIN LATERAL (SELECT t.n * 10 AS v) r",
            "SELECT t.id, r.v FROM t, (SELECT t.n * 10 AS v) r",
            "SELECT id, v FROM t, (SELECT n * 10 AS v) r",
            "SELECT t.id, r.v FROM t LEFT JOIN LATERAL (SELECT t.n * 10 AS v) r ON true",
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), tens, "{sql}");
        }
        let got = run(&ctx, "SELECT t.id, r.v FROM t JOIN LATERAL (SELECT t.n + 1 AS v WHERE t.id <> 3) r ON r.v > 2").await.expect("WHERE and ON");
        assert_eq!(got, rows(&["1,3"]));
        let got = run(&ctx, "SELECT t.id, s.w FROM t, LATERAL (SELECT t.n * 10 AS v) r, LATERAL (SELECT r.v + t.id AS w) s").await.expect("chained");
        assert_eq!(got, rows(&["1,21", "2,12", "3,33"]));
        // (one that reads the left row only in its WHERE stays DataFusion's, as before)
        let got = run(&ctx, "SELECT t.id, r.one FROM t CROSS JOIN LATERAL (SELECT 1 AS one WHERE t.n > 1) r").await.expect("DataFusion's");
        assert_eq!(got, rows(&["1,1", "3,1"]));
    }

    /// DuckDB's LATERAL without the word: a FROM's subquery reading an earlier item by a name no enclosing select has.
    #[test]
    fn an_earlier_item_read_by_its_name_makes_a_lateral() {
        let marked = |sql: &str| {
            let mut stmt = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").pop().expect("one");
            functions(&mut stmt).expect(sql);
            stmt.to_string().contains("LATERAL")
        };
        for sql in [
            "SELECT * FROM t, (SELECT t.n AS v) r",
            "SELECT * FROM t JOIN (SELECT n * 2 AS v) r ON true",
            "SELECT * FROM t, u, (SELECT u.id + t.n AS v) r",
            "SELECT * FROM t, (SELECT x.n FROM t AS x WHERE x.n = t.n) r",
        ] {
            assert!(marked(sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM t, (SELECT 1 AS v) r",
            "SELECT * FROM t, (SELECT o.n FROM o) r",
            "SELECT * FROM (SELECT t.n AS v) r, t",
            "SELECT * FROM t FULL JOIN (SELECT n AS v) r ON true",
            "SELECT * FROM t RIGHT JOIN (SELECT t.n AS v) r ON true",
            // (a name the enclosing select has is its, as Postgres reads it; a bare name inside another select may be its too)
            "SELECT (SELECT r.v FROM u, (SELECT t.n AS v) r) FROM t",
            "SELECT (SELECT r.v FROM u, (SELECT n AS v) r) FROM t",
        ] {
            assert!(!marked(sql), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_plain_correlated_subquery_is_as_before() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT t.id, (SELECT max(v) FROM (SELECT 1 AS v) w WHERE w.v = t.n) AS m FROM t").await.expect("a correlated subquery");
        assert_eq!(got, rows(&["1,", "2,1", "3,"]));
    }

    /// A subquery over a set function of its outer query's columns (`generate_series(1, t.n)`, `unnest(t.xs)`) answers
    /// as Postgres's does, once for each outer row: a count over no rows is 0, a NULL or empty list gives none, and an
    /// EXISTS and a join inside the subquery read them too.
    #[tokio::test]
    async fn a_subquery_over_a_function_of_its_outer_rows_answers_for_each() {
        let ctx = session().await.expect("a session");
        for (sql, want) in [
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS k) FROM t", &["1,2", "2,1", "3,3"][..]),
            ("SELECT o.id, (SELECT count(*) FROM unnest(o.xs) AS u(x)), (SELECT sum(x) FROM unnest(o.xs) AS u(x)) FROM t AS o", &["1,3,6", "2,0,", "3,0,"]),
            ("SELECT t.id, (SELECT string_agg(CAST(v AS VARCHAR), '-' ORDER BY v DESC) FROM generate_series(t.n - 1, t.n * 2) AS g(v) WHERE v > 1) FROM t", &["1,4-3-2", "2,2", "3,6-5-4-3-2"]),
            ("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM generate_series(1, t.n) AS g(v) WHERE v = 3)", &["3"]),
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) JOIN t AS u ON u.id = g.v + 1) FROM t", &["1,2", "2,1", "3,2"]),
            ("SELECT t.id, (SELECT count(*) FROM unnest(t.xs)) FROM t", &["1,3", "2,0", "3,0"]),
            ("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM unnest(t.xs) e WHERE e = 2)", &["1"]),
            // (other columns of the outer table read in the subquery too, a NULL as a value: id 2's xs is NULL, so all its one
            // row counts; a list read at each position, as BI tools' catalog queries read one; a list made of what is read)
            ("SELECT t.id, (SELECT count(*) FROM unnest(coalesce(t.xs, make_array(0)))) FROM t", &["1,3", "2,1", "3,0"]),
            ("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM unnest(make_array(t.n, 0)) e WHERE e = 2)", &["1"]),
            ("SELECT t.id, (SELECT max(t.id * 10 + k) FROM generate_series(1, t.n) AS k) FROM t", &["1,12", "2,21", "3,33"]),
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS k WHERE t.xs IS NULL OR k > 1) FROM t", &["1,1", "2,1", "3,2"]),
            ("SELECT t.id, (SELECT string_agg(CAST(t.xs[k] AS VARCHAR), ',' ORDER BY k) FROM generate_series(1, t.n) AS k) FROM t", &["1,1,2", "2,", "3,"]),
            // (a query nested in it that names a table of its own as the outer one is named reads its own: Postgres's 4, 3, 5)
            ("SELECT t.id, (SELECT max(k) + (SELECT max(t.id) FROM t AS t WHERE t.id < 3) FROM generate_series(1, t.n) AS k) FROM t", &["1,4", "2,3", "3,5"]),
            // (a query nested in it that names the outer table under another name reads the outer table's columns: its `t.id`
            // is the outer row's)
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS k WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id + k)) FROM t", &["1,2", "2,1", "3,0"]),
            // (a LEFT join after the function keeps its rows with NULLs; the division runs over the rows the outer WHERE keeps
            // only, as Postgres evaluates it)
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) LEFT JOIN t AS u ON u.id = g.v + 1) FROM t", &["1,2", "2,1", "3,3"]),
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t WHERE t.n <> 1", &["1,6", "3,3"]),
            ("SELECT t.id, (SELECT max(t.id * 10 + k) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t WHERE t.id IN (1, 3) AND NOT t.n = 1", &["1,16", "3,33"]),
            // (an outer join beside it, whichever side the function reads)
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t LEFT JOIN t AS u ON u.id = t.id + 10 WHERE t.n <> 1", &["1,6", "3,3"]),
            ("SELECT u.id, (SELECT count(*) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t AS u LEFT JOIN t ON t.id = u.id WHERE t.n <> 1", &["1,6", "3,3"]),
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t AS u RIGHT JOIN t ON u.id = t.id WHERE t.n <> 1", &["1,6", "3,3"]),
            ("SELECT u.id, (SELECT count(*) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t AS u LEFT JOIN t ON t.id = u.id + 10 WHERE t.n <> 1 OR t.n IS NULL", &["1,0", "2,0", "3,0"]),
            // (a list's length is NULL over a NULL list, whose rows are none: `generate_subscripts(t.xs, 1)`, as `pg_functions::subscripts` writes it)
            ("SELECT t.id, (SELECT sum(t.xs[k]) FROM unnest(generate_series(1, CAST(array_length(t.xs, 1) AS BIGINT))) AS k(k)) FROM t", &["1,6", "2,", "3,"]),
            // (a subquery of the FROM that only lists the function's rows is written as the function is: Rails reads a key's columns so)
            ("SELECT t.id, (SELECT max(x.e) FROM (SELECT k, t.xs[k] AS e FROM generate_series(1, t.n) AS k) x) FROM t", &["1,2", "2,", "3,"]),
            ("SELECT t.id, (SELECT max(x.n + x.k) FROM (SELECT k, t.n FROM generate_series(1, t.n) AS k) x) FROM t", &["1,4", "2,2", "3,6"]),
            // (what an inner join's ON says of the outer row stands in the WHERE: DataFusion lost the join's own columns beside one)
            ("SELECT t.id, (SELECT max(u.id * 10 + x.j) FROM (SELECT k AS j FROM generate_series(1, t.n) AS k) x JOIN t AS u ON u.id = x.j AND u.n = t.n) FROM t", &["1,11", "2,", "3,33"]),
            ("SELECT t.id, (SELECT max(u.id * 10 + k) FROM generate_series(1, t.n) AS k INNER JOIN t AS u ON (u.id = k OR u.id = 9) AND u.n = t.n) FROM t", &["1,11", "2,", "3,33"]),
            // (one that makes one row of the function's; one beside a table of the outer one's name; one under a WITH of that name)
            ("SELECT t.id, (SELECT max(x.c) FROM (SELECT count(*) AS c FROM unnest(t.xs)) x) FROM t", &["1,3", "2,0", "3,0"]),
            ("SELECT t.id, (SELECT max(x.e + t.id) FROM (SELECT k AS e FROM generate_series(1, t.n) AS k) x JOIN t ON t.id = x.e) FROM t", &["1,4", "2,2", "3,6"]),
            ("SELECT t.id, (WITH t AS (SELECT 1 AS n) SELECT count(*) FROM generate_series(1, t.n) AS k) FROM t", &["1,2", "2,1", "3,3"]),
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), rows(want), "{sql}");
        }
    }

    /// A query in an inner join's ON decides which rows it makes, and so what a RIGHT join after it pads: the ON's count over
    /// each `t.n` is its own, the join makes none, and every `w` row is padded and kept.
    #[tokio::test]
    async fn a_query_in_an_inner_on_before_a_right_join_leaves_the_padded_rows() {
        let ctx = session().await.expect("a session");
        let sql = "SELECT w.id FROM t JOIN t AS u ON (SELECT count(*) FROM generate_series(1, t.n) AS k) = 0 RIGHT JOIN t AS w ON true WHERE t.n IS NULL OR t.n <> 2";
        assert_eq!(run(&ctx, sql).await.expect(sql), rows(&["1", "2", "3"]), "{sql}");
    }

    /// A RIGHT or FULL join after a function over an outer column keeps rows with NULLs on the function's side.
    #[tokio::test]
    async fn a_right_or_full_join_after_the_function_counts_the_rows_it_pads() {
        let ctx = session().await.expect("a session");
        for sql in [
            "SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) RIGHT JOIN t AS u ON u.id = g.v) FROM t",
            "SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) FULL JOIN t AS u ON u.id = g.v) FROM t",
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), rows(&["1,3", "2,3", "3,3"]), "{sql}");
        }
    }

    /// `unnest` of several lists `WITH ORDINALITY` zips them, as Postgres does: a row for each position of the longest, a
    /// shorter one's NULL past its end, each numbered, over a column too; with no alias's columns, named apart.
    #[tokio::test]
    async fn unnest_of_several_lists_with_ordinality_zips_them() {
        let ctx = session().await.expect("a session");
        for (sql, want) in [
            ("SELECT u.x, u.y, u.o FROM unnest(make_array(1, 2, 3), make_array('a', 'b')) WITH ORDINALITY AS u(x, y, o)", &["1,a,1", "2,b,2", "3,,3"][..]),
            ("SELECT t.id, u.x, u.y, u.o FROM t, unnest(t.xs, make_array(t.n)) WITH ORDINALITY AS u(x, y, o)", &["1,1,2,1", "1,2,,2", "1,3,,3", "2,,1,1", "3,,3,1"]),
            ("SELECT u.unnest, u.unnest_2, u.ordinality FROM unnest(make_array(7), make_array(8, 9)) WITH ORDINALITY AS u", &[",9,2", "7,8,1"]),
            ("SELECT t.id, u.x, u.o FROM t LEFT JOIN LATERAL unnest(t.xs, make_array(t.n)) WITH ORDINALITY AS u(x, y, o) ON u.x > 1", &["1,2,2", "1,3,3", "2,,", "3,,"]),
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), rows(want), "{sql}");
        }
    }

    /// Lists of one text are as many columns: two of the same values, two empty ones, two that differ by a cast alone.
    #[tokio::test]
    async fn unnest_of_equal_lists_zips_them() {
        let ctx = session().await.expect("a session");
        for (sql, want) in [
            ("SELECT x + 1, y FROM unnest(make_array(1, 2), make_array(1, 2)) AS u(x, y)", &["2,1", "3,2"][..]),
            ("SELECT * FROM unnest(CAST(make_array() AS INT[]), CAST(make_array() AS TEXT[])) AS u(x, y)", &[]),
            ("SELECT x, y FROM unnest(CAST(make_array('01') AS INT[]), CAST(make_array('01') AS TEXT[])) AS u(x, y)", &["1,01"]),
            ("SELECT x, y FROM unnest(CAST(make_array(NULL) AS INT[]), CAST(make_array(NULL) AS TEXT[]), make_array(NULL)) AS u(x, y)", &[","]),
            ("SELECT t.id, u.x, u.y FROM t, unnest(t.xs, t.xs) AS u(x, y)", &["1,1,1", "1,2,2", "1,3,3"]),
            ("SELECT t.id, u.x, u.y FROM t LEFT JOIN LATERAL unnest(t.xs, make_array(t.n)) AS u(x, y) ON true", &["1,1,2", "1,2,", "1,3,", "2,,1", "3,,3"]),
            ("SELECT t.id, u.x, u.y FROM t LEFT JOIN LATERAL unnest(t.xs, t.xs) AS u(x, y) ON true", &["1,1,1", "1,2,2", "1,3,3", "2,,", "3,,"]),
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), rows(want), "{sql}");
        }
    }

    /// `WITH ORDINALITY` numbers each row's own list from 1: the positions restart for each row of the FROM.
    #[tokio::test]
    async fn with_ordinality_restarts_its_positions_for_each_row() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT t.id, g.v, g.o FROM t, generate_series(t.n, t.n + 1) WITH ORDINALITY AS g(v, o)").await.expect("ordinality over a column");
        assert_eq!(got, rows(&["1,2,1", "1,3,2", "2,1,1", "2,2,2", "3,3,1", "3,4,2"]));
        let got = run(&ctx, "SELECT t.id, ordinality FROM t, unnest(t.xs) WITH ORDINALITY").await.expect("unnest with no alias");
        assert_eq!(got, rows(&["1,1", "1,2", "1,3"]));
    }

    /// A constant call is a table of its own; a NULL or an empty list gives no rows.
    #[tokio::test]
    async fn with_ordinality_over_a_constant_and_an_empty_list() {
        let ctx = session().await.expect("a session");
        let got = run(&ctx, "SELECT g.v, g.o FROM generate_series(5, 7) WITH ORDINALITY AS g(v, o)").await.expect("a constant");
        assert_eq!(got, rows(&["5,1", "6,2", "7,3"]));
        let got = run(&ctx, "SELECT u.x, u.o FROM unnest(make_array(9, 8)) WITH ORDINALITY AS u(x, o)").await.expect("unnest of a constant");
        assert_eq!(got, rows(&["8,2", "9,1"]));
        let got = run(&ctx, "SELECT t.id, u.x, u.o FROM t, unnest(t.xs) WITH ORDINALITY AS u(x, o)").await.expect("NULL and empty lists");
        assert_eq!(got, rows(&["1,1,1", "1,2,2", "1,3,3"]));
    }

    /// What this rewrite doesn't take under `WITH ORDINALITY` is refused by name, since DataFusion would drop the flag.
    #[test]
    fn with_ordinality_refused_by_name_where_not_taken() {
        for (sql, call) in [
            ("SELECT * FROM t, my_function(t.n) WITH ORDINALITY", "my_function(…)"),
        ] {
            let mut stmt = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").pop().expect("one");
            let err = functions(&mut stmt).expect_err(sql);
            assert!(err.to_string().contains(&format!("WITH ORDINALITY over {call} is not supported yet")), "{sql}: {err}");
        }
    }
}
