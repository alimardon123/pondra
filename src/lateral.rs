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
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{not_impl_err, plan_err, Column, DFSchema, DataFusionError, NullHandling, Result, ScalarValue, UnnestOptions};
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

/// Whether a step is a join this rule takes (`takes`; the refusal `takes` makes is the rule's own, and `Err` says so). The
/// rule's skip and its look both ask it of each step.
fn ours_at(step: &LogicalPlan) -> Result<bool> {
    match step {
        LogicalPlan::Join(j) => takes(j),
        _ => Ok(false),
    }
}

impl Looks for Lateral {
    /// A join this rule takes, or one whose refusal it gives (`takes` fails), or an unnest: `stray_outer` refuses a function's
    /// rows over an outer column whether or not a join is taken, and it looks at unnests.
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        ours_at(step).unwrap_or(true) || matches!(step, LogicalPlan::Unnest(_))
    }
}

impl AnalyzerRule for Lateral {
    fn name(&self) -> &str { "pondra_lateral" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        // (most plans have no lateral of this rule's: they are handed back as they came, never rebuilt)
        let mut ours = false;
        plan.apply_with_subqueries(|p| {
            ours = ours_at(p)?;
            Ok(if ours { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if !ours {
            stray_outer(&plan)?;
            return Ok(plan);
        }
        let plan = crate::optimize::plans_told(plan, &mut |plan| {
            let ours = ours_at(&plan)?;
            if !ours {
                return Ok(Transformed::no(plan)); // (every other lateral is DataFusion's, as before)
            }
            match plan {
                LogicalPlan::Join(j) => Ok(Transformed::yes(join(j)?)),
                plan => Ok(Transformed::no(plan)),
            }
        })
        .data()?;
        stray_outer(&plan)?;
        Ok(plan)
    }
}

/// Refuses a function's rows over a column of an outer query, as in `(SELECT count(*) FROM
/// jsonb_array_elements(t.doc))` or `EXISTS (SELECT 1 FROM unnest(t.xs) …)`. The rule above has already
/// turned the outer references of each join it takes into columns of the left side, so an outer
/// reference left under an `Unnest` is one DataFusion's physical planner can't run: it would fail with
/// its own words. Looks at subqueries too, since that is where these sit.
fn stray_outer(plan: &LogicalPlan) -> Result<()> {
    let mut outer: Vec<String> = vec![];
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Unnest(u) = node {
            u.input.apply(|under| {
                if let LogicalPlan::Projection(p) = under {
                    for e in &p.expr {
                        e.apply(|e| {
                            if let Expr::OuterReferenceColumn(_, c) = e {
                                let name = c.to_string();
                                if !outer.contains(&name) {
                                    outer.push(name);
                                }
                            }
                            Ok(TreeNodeRecursion::Continue)
                        })?;
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if outer.is_empty() {
        return Ok(());
    }
    let message = format!(
        "a function's rows over a column of an outer query (in a subquery: {}) aren't taken yet: join them in that query's FROM, as FROM t, jsonb_array_elements(t.doc) AS e, then filter or group there",
        outer.join(", ")
    );
    Err(DataFusionError::External(Box::new(crate::codes::Coded("0A000", message))))
}

/// Whether a join is a lateral over a function's rows, or a lateral of one row computed from the left row's columns,
/// that this rule rewrites. A LEFT one that one pass can't pad (Postgres keeps each left row with NULLs when its list is
/// empty or its row filtered out) is refused by name.
fn takes(j: &Join) -> Result<bool> {
    let mut chain = vec![];
    let subquery = match j.right.as_ref() {
        LogicalPlan::SubqueryAlias(a) => matches!(a.input.as_ref(), LogicalPlan::Subquery(_)),
        LogicalPlan::Subquery(_) => true,
        _ => false,
    };
    if !subquery || !j.on.is_empty() || !matches!(j.join_type, JoinType::Inner | JoinType::Left) || !chain_of(&j.right, &mut chain) {
        return Ok(false);
    }
    let left = j.left.schema();
    let mut outer = vec![];
    let mut nested = false;
    for e in chain.iter().flat_map(|p| p.expressions()) {
        e.apply(|e| {
            match e {
                Expr::OuterReferenceColumn(_, c) => outer.push(c.clone()),
                Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => nested = true,
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    if nested || outer.is_empty() || outer.iter().any(|c| left.index_of_column(c).is_err()) {
        return Ok(false);
    }
    if !chain.iter().any(|p| matches!(p, LogicalPlan::Unnest(_))) {
        // (one row made from each left row, `LATERAL (SELECT t.n * 10 AS v)`: DataFusion decorrelates one that reads the
        // left side only in its WHERE, as before, and can't run one that computes from it, which this rule runs as a
        // projection of each left row. A LEFT one keeps each left row only when nothing filters its one row: ON true, no WHERE)
        if !chain.iter().any(|p| matches!(p, LogicalPlan::Projection(p) if p.expr.iter().any(reads_outer))) {
            return Ok(false);
        }
        if j.join_type == JoinType::Left && !(padded(j) && !chain.iter().any(|p| matches!(p, LogicalPlan::Filter(_)))) {
            return not_impl_err!("LEFT JOIN LATERAL over {} with a WHERE or an ON condition is not supported yet: join it ON true, and write the condition in its SELECT, CASE WHEN … THEN … END", name_of(&j.right));
        }
        return Ok(true);
    }
    if j.join_type == JoinType::Left && !(padded(j) && one_unnest(&chain)) {
        return not_impl_err!("LEFT JOIN LATERAL over {} is not supported yet: it takes ON true, and one unnest or set function whose columns are its own, or read from them by a field, a JSON operator or a cast", name_of(&j.right));
    }
    Ok(true)
}

/// Whether an expression reads a column of the outer query.
fn reads_outer(e: &Expr) -> bool { e.exists(|e| Ok(matches!(e, Expr::OuterReferenceColumn(..)))).unwrap_or(false) }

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
/// JSON marks of a set function's values (`pg_json_make.rs`), and the JSON operators (`->`, `#>`, `#>>` are
/// `pg_json.rs`'s; `->>` is datafusion-functions-json's).
const STRICT: [&str; 7] = ["get_field", "pondra_as_json", "pondra_as_jsonb", "json_object_field", "json_as_text", "pondra_json_path", "pondra_json_path_text"];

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

/// What the right side is called in an error: its alias.
fn name_of(right: &LogicalPlan) -> String {
    match right {
        LogicalPlan::SubqueryAlias(a) => a.alias.to_string(),
        _ => "a subquery".to_string(),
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
        /// Their plain tables, by the names they give their columns, with the WHERE terms each carries (`plain_tables`),
        /// outermost first.
        outer: Vec<Vec<(String, ast::ObjectName, Vec<ast::Expr>)>>,
        /// The correlated set functions written so far (`correlated`), so each one's hidden names are its own.
        hidden: usize,
        /// For each query this one is inside, whether it is a FROM's derived table (`correlated` writes only an
        /// expression's subquery: a LATERAL derived table's left side is the Lateral rule's), and whether the next query is.
        derived: Vec<bool>,
        next_derived: bool,
        /// And `outer` as it was before the query, where a WITH of its own hides one of those tables (`pre_visit_query`).
        unhidden: Vec<Option<Vec<Vec<(String, ast::ObjectName, Vec<ast::Expr>)>>>>,
        implicit: bool,
        /// Whether the statement has a FROM call `correlated` could write (`over_columns`): without one, no select's plain
        /// tables or WHERE terms are read, and no select is looked at.
        calls: bool,
    }
    impl VisitorMut for Functions {
        type Break = ();

        fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
            self.implicit |= implicit(s, &self.enclosing);
            let derived = self.derived.last().copied().unwrap_or(false);
            match if derived || !self.calls { Ok(false) } else { correlated(s, &self.enclosing, &self.outer, &mut self.hidden) } {
                Ok(changed) => self.changed |= changed,
                Err(e) => {
                    self.failed = Some(e);
                    return ControlFlow::Break(());
                }
            }
            self.enclosing.push(from_names(s));
            self.outer.push(if self.calls { plain_tables(s) } else { vec![] });
            ControlFlow::Continue(())
        }

        fn post_visit_select(&mut self, _: &mut ast::Select) -> ControlFlow<()> {
            self.enclosing.pop();
            self.outer.pop();
            ControlFlow::Continue(())
        }

        fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
            self.derived.push(std::mem::take(&mut self.next_derived));
            // (a table read again by its name (`over_outer`) would be the WITH's here, another's rows: it is not read again)
            let made: Vec<String> = q.with.iter().flat_map(|w| &w.cte_tables).map(|c| crate::text::ident(&c.alias.name)).collect();
            let hides = |t: &ast::ObjectName| t.0.len() == 1 && last(t).is_some_and(|n| made.contains(&crate::text::ident(&n)));
            let any = self.outer.iter().flatten().any(|(_, t, _)| hides(t));
            self.unhidden.push(any.then(|| self.outer.clone()));
            if any {
                self.outer.iter_mut().for_each(|tables| tables.retain(|(_, t, _)| !hides(t)));
            }
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
            self.derived.pop();
            if let Some(outer) = self.unhidden.pop().flatten() {
                self.outer = outer;
            }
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
            self.next_derived = matches!(f, ast::TableFactor::Derived { .. });
            ControlFlow::Continue(())
        }
    }
    struct Calls;
    impl Visitor for Calls {
        type Break = ();
        fn pre_visit_table_factor(&mut self, f: &ast::TableFactor) -> ControlFlow<()> {
            match over_columns(f).is_some() {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }
    }
    let calls = crate::walk::visit(&*stmt, &mut Calls).is_break();
    let mut f = Functions { changed: false, failed: None, enclosing: vec![], outer: vec![], hidden: 0, derived: vec![], next_derived: false, unhidden: vec![], implicit: false, calls };
    let _ = crate::walk::visit_mut(stmt, &mut f);
    if let Some(e) = f.failed {
        return Err(e);
    }
    if f.implicit {
        crate::lateral_join::rewrite(stmt)?; // (a top N per group written without the word: a join, as with it)
    }
    Ok(f.changed || f.implicit)
}

/// An expression's subquery's FROM items that call a set function over columns of an enclosing select alone, as `FROM
/// generate_series(1, c.relnatts) AS k` reads its outer query's `c`: Postgres makes the function's rows again for each
/// outer row, and DataFusion can't plan a function's rows over an outer column. Each is written as the function's rows
/// for each distinct value of those columns, read from their table again (`SELECT DISTINCT c.relnatts FROM pg_class AS
/// c`), and matched to the outer row by an `=` this select's WHERE gains (`k.__outer0_0 = c.relnatts`), a correlated
/// subquery DataFusion plans as a join. The `=` never matches a NULL, which is right because each argument gives NULL
/// over a NULL column (`strict`), and a set function's rows over a NULL are none. Every other column of that table the
/// select reads (`string_agg(c.relname || k)`, `i.indoption[k - 1]`) is carried beside them too, and read there in its
/// place: DataFusion plans no other outer reference in such a subquery. One is matched by its text, NULL as its own
/// (`carried`), as a NULL there is a value the outer row has. Only where a WHERE keeps the item's rows as its own place
/// would (the FROM item, or one of an inner or cross join, with only inner, cross or left joins after it), the columns
/// are one plain table's, and the select shows no `*` (which would show the hidden columns). Equal values are one
/// distinct value, as `=` finds them: floats' -0 and 0, which DISTINCT may keep apart, are where the two could differ.
/// Whether any was. A FROM's subquery that only reads such a function is written so too (`lifted`), and what the inner joins'
/// ONs say of an outer row then stands in the WHERE (`outer_on`).
///
/// The derived table carries the outer select's own WHERE terms over its table (`over_outer`), so its distinct values
/// are those of the rows the outer query keeps, and a term that fails on a row the outer query drops (`6 / (t.n - 1)`
/// over `t.n = 1`) is never evaluated there. Why that is the same set of values: a row the outer select keeps passes its
/// WHERE, so its table's columns pass each such term; and where an ON of its FROM item reads a query, only a table no
/// outer join pads carries them (`plain_tables`), so a row that ON matched differently for want of a value is one the
/// WHERE drops anyway. An item is rewritten only where every join after it keeps the item's rows with their NULLs (inner,
/// cross or left): a RIGHT or FULL join keeps rows the item's `=` would drop, and then the item is left as written,
/// which DataFusion refuses.
fn correlated(s: &mut ast::Select, enclosing: &[Vec<String>], outer: &[Vec<(String, ast::ObjectName, Vec<ast::Expr>)>], hidden: &mut usize) -> anyhow::Result<bool> {
    let star = |i: &ast::SelectItem| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..));
    if enclosing.is_empty() || s.projection.iter().any(star) {
        return Ok(false);
    }
    let here = from_names(s);
    // (every two-part column the select reads, by its qualifier: what an item over that qualifier carries)
    let mut own = Own { names: vec![], read: vec![], carry: &[] };
    let _ = crate::walk::visit(&*s, &mut own);
    let read = own.read;
    // (each item's rows, made before any is put in, then the select's reads of what they carry, then the items)
    let (mut made, mut on, mut carry): (Vec<(usize, Option<usize>, ast::TableFactor)>, Vec<ast::Expr>, Vec<(String, ast::Ident, Vec<(String, String)>)>) = (vec![], vec![], vec![]);
    for (i, t) in s.from.iter().enumerate() {
        let items = std::iter::once((None, &t.relation, &t.joins[..])).chain(t.joins.iter().enumerate().filter(|(_, j)| inner(&j.join_operator)).map(|(j, x)| (Some(j), &x.relation, &t.joins[j + 1..])));
        for (j, f, after) in items {
            if !kept_after(after) {
                continue;
            }
            let first = |qn: &str| !carry.iter().any(|(q, _, _)| q == qn);
            if let Some(o) = over_outer(f, &here, enclosing, outer, hidden, &read, &first)? {
                made.push((i, j, o.rows));
                on.extend(o.matched);
                if let Some(c) = o.carried {
                    carry.push(c);
                }
            } else if let Some((rows, matched)) = lifted(f, &here, enclosing, outer, hidden)? {
                made.push((i, j, rows));
                on.extend(matched);
            }
        }
    }
    if on.is_empty() {
        return Ok(false);
    }
    let _ = crate::walk::visit_mut(&mut *s, &mut Own { names: vec![], read: vec![], carry: &carry });
    for (i, j, rows) in made {
        match j {
            None => s.from[i].relation = rows,
            Some(j) => s.from[i].joins[j].relation = rows,
        }
    }
    on.extend(outer_on(s, &here, enclosing));
    let own = s.selection.take().map(|w| ast::Expr::Nested(Box::new(w)));
    s.selection = all_of(own.into_iter().chain(on));
    Ok(true)
}

/// The terms ANDed, left to right, as the text of it reads: the tree is kept as its text's parse (`text::text_kept`).
fn all_of(terms: impl Iterator<Item = ast::Expr>) -> Option<ast::Expr> {
    terms.reduce(|a, b| ast::Expr::BinaryOp { left: Box::new(a), op: ast::BinaryOperator::And, right: Box::new(b) })
}

/// A FROM's subquery that lists what it reads of one set function over an outer row's columns, and no more (Rails' foreign keys: `FROM
/// (SELECT k, c.conkey[k] AS n FROM generate_subscripts(c.conkey, 1) AS k) x JOIN pg_attribute a ON a.attnum = x.n`): the subquery
/// as `correlated` writes one, the values its rows are of among its columns, with the `=`s that match them to the outer row, for the
/// select it stands in. It sees that select's outer row and none of its FROM (`here`), so one that reads a name that FROM has too is
/// left as written: the `=`s would read the select's own there (`… FROM (SELECT k FROM generate_series(1, t.n) k) x JOIN t ON …`).
/// None for any other FROM item: a clause more, or a call in its list, may make one row of several.
fn lifted(f: &ast::TableFactor, here: &[String], enclosing: &[Vec<String>], outer: &[Vec<(String, ast::ObjectName, Vec<ast::Expr>)>], hidden: &mut usize) -> anyhow::Result<Option<(ast::TableFactor, Vec<ast::Expr>)>> {
    let ast::TableFactor::Derived { lateral: false, subquery, alias: Some(alias), sample: None } = f else { return Ok(None) };
    let ast::SetExpr::Select(select) = subquery.body.as_ref() else { return Ok(None) };
    let [ast::TableWithJoins { relation, joins }] = &select.from[..] else { return Ok(None) };
    let list = select.projection.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
    let calls = crate::walk::visit_expressions(&select.projection, |e| if matches!(e, ast::Expr::Function(_)) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break();
    if calls || !joins.is_empty() || !alias.columns.is_empty() || crate::text::print(&**subquery) != format!("SELECT {list} FROM {}", crate::text::print(relation)) {
        return Ok(None);
    }
    if free_names(subquery).iter().any(|q| here.contains(q)) {
        return Ok(None);
    }
    let (mut subquery, mut terms, mut matched) = (subquery.clone(), vec![], vec![]);
    let ast::SetExpr::Select(select) = subquery.body.as_mut() else { return Ok(None) };
    // (a column with no name of its own keeps the one it had: carried, it is read by a hidden one)
    for item in &mut select.projection {
        if let ast::SelectItem::UnnamedExpr(e) = item {
            if let Some(alias) = qualified(e).map(|(_, c)| c.clone()) {
                *item = ast::SelectItem::ExprWithAlias { expr: e.clone(), alias };
            }
        }
    }
    if !correlated(select, enclosing, outer, hidden)? {
        return Ok(None);
    }
    if let Some(w) = select.selection.take() {
        crate::lateral_join::conjuncts(&w, &mut terms);
    }
    for term in terms {
        let ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } = term else { return Ok(None) };
        let ast::Expr::CompoundIdentifier(value) = *left else { return Ok(None) };
        let Some(name) = value.last().cloned() else { return Ok(None) };
        select.projection.push(ast::SelectItem::ExprWithAlias { expr: ast::Expr::CompoundIdentifier(value), alias: name.clone() });
        matched.push(ast::Expr::BinaryOp { left: Box::new(ast::Expr::CompoundIdentifier(vec![alias.name.clone(), name])), op: ast::BinaryOperator::Eq, right });
    }
    Ok(Some((ast::TableFactor::Derived { lateral: false, subquery, alias: Some(alias.clone()), sample: None }, matched)))
}

/// The terms of a select's inner joins' ONs that read a column of the outer row, taken out of them for its WHERE, where they mean
/// the same (`kept_after`): DataFusion plans an outer column there, and loses its own beside one in an ON ("No field named …").
fn outer_on(s: &mut ast::Select, here: &[String], enclosing: &[Vec<String>]) -> Vec<ast::Expr> {
    let theirs = |e: &ast::Expr| {
        let mut own = Own { names: vec![], read: vec![], carry: &[] };
        let _ = crate::walk::visit(e, &mut own);
        own.read.iter().map(|(q, _)| crate::text::ident(q)).any(|q| !here.contains(&q) && enclosing.iter().any(|names| names.contains(&q)))
    };
    let mut out = vec![];
    for t in &mut s.from {
        for j in 0..t.joins.len() {
            let kept = kept_after(&t.joins[j + 1..]);
            let (ast::JoinOperator::Join(ast::JoinConstraint::On(on)) | ast::JoinOperator::Inner(ast::JoinConstraint::On(on))) = &mut t.joins[j].join_operator else { continue };
            if kept && theirs(on) {
                let mut terms = vec![];
                crate::lateral_join::conjuncts(on, &mut terms);
                let (outer, rest): (Vec<_>, Vec<_>) = terms.into_iter().map(|t| ast::Expr::Nested(Box::new(t))).partition(|e| theirs(e));
                *on = all_of(rest.into_iter()).unwrap_or(ast::Expr::value(ast::Value::Boolean(true)));
                out.extend(outer);
            }
        }
    }
    out
}

/// The two-part columns a select reads in its own expressions (`read`), and their reads put where an item carries them
/// (`carry`: a qualifier, the item's alias, each column by its hidden name). A read is the outer table's unless a select
/// between it and the walk's root names that qualifier in its own FROM: `(SELECT max(t.id) FROM t AS t)` reads its own
/// `t` (L3's review of #1842), while `EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id)` reads the outer `t` (L3's review
/// of #1850). `names` holds the FROM names of each select the walk is inside.
struct Own<'a> {
    names: Vec<Vec<String>>,
    read: Vec<(ast::Ident, ast::Ident)>,
    carry: &'a [(String, ast::Ident, Vec<(String, String)>)],
}

/// Whether a select between the walk and a read names the read's qualifier in its own FROM.
fn shadowed(names: &[Vec<String>], q: &ast::Ident) -> bool {
    let qn = crate::text::ident(q);
    names.iter().flatten().any(|n| *n == qn)
}

impl Visitor for Own<'_> {
    type Break = ();
    fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<()> {
        self.names.push(from_names(s));
        ControlFlow::Continue(())
    }
    fn post_visit_select(&mut self, _: &ast::Select) -> ControlFlow<()> {
        self.names.pop();
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
        if let Some((q, c)) = qualified(e).filter(|(q, _)| !shadowed(&self.names, q)) {
            if !self.read.iter().any(|(rq, rc)| crate::text::ident(rq) == crate::text::ident(q) && crate::text::ident(rc) == crate::text::ident(c)) {
                self.read.push((q.clone(), c.clone()));
            }
        }
        ControlFlow::Continue(())
    }
}

impl VisitorMut for Own<'_> {
    type Break = ();
    fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<()> {
        self.names.push(from_names(s));
        ControlFlow::Continue(())
    }
    fn post_visit_select(&mut self, _: &mut ast::Select) -> ControlFlow<()> {
        self.names.pop();
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        let stack = &self.names;
        let to = qualified(e).filter(|(q, _)| !shadowed(stack, q)).and_then(|(q, c)| {
            let (_, k, cols) = self.carry.iter().find(|(qn, _, _)| *qn == crate::text::ident(q))?;
            cols.iter().find(|(cn, _)| *cn == crate::text::ident(c)).map(|(_, h)| (k.clone(), ast::Ident::new(h.clone())))
        });
        match (e, to) {
            (ast::Expr::CompoundIdentifier(p), Some((k, h))) => *p = vec![k, h],
            (ast::Expr::CompoundFieldAccess { root, access_chain }, Some((k, h))) => {
                **root = ast::Expr::Identifier(k);
                access_chain[0] = ast::AccessExpr::Dot(ast::Expr::Identifier(h));
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// The qualifier and column a two-part name reads: alone (`t.xs`), or with steps after it (`t.xs[k]`, which the parser
/// keeps as the qualifier with the column's step and the subscript's). A longer name (`s.t.xs[k]`) is none.
fn qualified(e: &ast::Expr) -> Option<(&ast::Ident, &ast::Ident)> {
    match e {
        ast::Expr::CompoundIdentifier(p) if p.len() == 2 => Some((&p[0], &p[1])),
        ast::Expr::CompoundFieldAccess { root, access_chain } => match (&**root, access_chain.first(), access_chain.get(1)) {
            (ast::Expr::Identifier(q), Some(ast::AccessExpr::Dot(ast::Expr::Identifier(c))), next) if !matches!(next, Some(ast::AccessExpr::Dot(_))) => Some((q, c)),
            _ => None,
        },
        _ => None,
    }
}

/// What `over_outer` makes of a FROM item: the derived table of its rows, the `=`s that match it to the outer row, and,
/// for the first item over its table, that table's qualifier, the item's alias and each column it carries by its hidden
/// name (the select's reads of them go there).
struct Over {
    rows: ast::TableFactor,
    matched: Vec<ast::Expr>,
    carried: Option<(String, ast::Ident, Vec<(String, String)>)>,
}

/// A FROM item's set-function call whose arguments read qualified columns, each NULL where a column is (`strict`), with
/// the columns: what `correlated` writes over an outer select's rows. None for any other item.
fn over_columns(f: &ast::TableFactor) -> Option<Vec<(ast::Ident, ast::Ident)>> {
    let call = call_of(f)?;
    let mut cols = vec![];
    let fits = SET_FUNCTIONS.contains(&call.name.value.to_lowercase().as_str()) && call.args.iter().all(|a| strict(a, &mut cols));
    (fits && !cols.is_empty()).then_some(cols)
}

/// One FROM item of `correlated`'s: the derived table of its rows over the distinct values of the outer columns it reads
/// (with the others of their table that the select reads, `read`, where `first` says it is the first item over it), with
/// those values beside them, and the `=` of each to its outer column. None where it isn't one.
fn over_outer(f: &ast::TableFactor, here: &[String], enclosing: &[Vec<String>], outer: &[Vec<(String, ast::ObjectName, Vec<ast::Expr>)>], hidden: &mut usize, read: &[(ast::Ident, ast::Ident)], first: &dyn Fn(&str) -> bool) -> anyhow::Result<Option<Over>> {
    let Some(mut cols) = over_columns(f) else { return Ok(None) };
    let (q, _) = cols[0].clone();
    let qn = crate::text::ident(&q);
    if cols.iter().any(|(x, _)| crate::text::ident(x) != qn) || here.contains(&qn) {
        return Ok(None);
    }
    // (the nearest enclosing select that names it, as SQL reads a qualifier, and its table there: only the select just
    // outside, as DataFusion plans a correlated subquery one select deep)
    let Some(at) = enclosing.iter().rposition(|names| names.contains(&qn)).filter(|at| at + 1 == enclosing.len()) else { return Ok(None) };
    let Some((_, table, terms)) = outer[at].iter().find(|(n, _, _)| *n == qn) else { return Ok(None) };
    let filter = match terms.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", terms.iter().map(|t| format!("({})", crate::text::print(t))).collect::<Vec<_>>().join(" AND ")),
    };
    let mut seen = vec![];
    cols.retain(|(_, c)| {
        let c = crate::text::ident(c);
        !seen.contains(&c) && {
            seen.push(c);
            true
        }
    });
    // (the table's other columns the select reads, carried by the first item over it: matched by their text)
    let others: Vec<ast::Ident> = match first(&qn) {
        true => read.iter().filter(|(x, c)| crate::text::ident(x) == qn && !seen.contains(&crate::text::ident(c))).map(|(_, c)| c.clone()).collect(),
        false => vec![],
    };
    let n = *hidden;
    *hidden += 1;
    let (d, hid, key) = (format!("__d{n}"), |j: usize| format!("__outer{n}_{j}"), |j: usize| format!("__key{n}_{j}"));
    // (the call over the distinct values' columns, written as any lateral call is)
    let mut over = f.clone();
    let _ = crate::walk::visit_expressions_mut(&mut over, |e| {
        if let ast::Expr::CompoundIdentifier(p) = e {
            if let Some(j) = cols.iter().position(|(_, c)| p.len() == 2 && crate::text::ident(&p[1]) == crate::text::ident(c)) {
                *p = vec![ast::Ident::new(d.clone()), ast::Ident::new(hid(j))];
            }
        }
        ControlFlow::<()>::Continue(())
    });
    let Some(rows) = written(&over)? else { return Ok(None) };
    let ast::TableFactor::Derived { alias: Some(alias), .. } = &rows else { return Ok(None) };
    let k = alias.name.clone();
    let a = cols.len();
    // (a NULL is '', a value its text and a dot: two values of one type print apart, nested ones too, as
    // `pondra_nested_text` quotes a string inside a list or struct where it must: `['a, b']`, `[a, b]`, `['NULL']`, `[NULL]`)
    let text = |c: &str| format!("coalesce(CAST({c} AS VARCHAR) || '.', '')");
    let mut values: Vec<String> = cols.iter().enumerate().map(|(j, (_, c))| format!("{q}.{c} AS {}", hid(j))).collect();
    let mut beside: Vec<String> = (0..a).map(|j| format!("{d}.{}", hid(j))).collect();
    let mut matched: Vec<String> = cols.iter().enumerate().map(|(j, (_, c))| format!("{k}.{} = {q}.{c}", hid(j))).collect();
    for (i, c) in others.iter().enumerate() {
        let j = a + i;
        values.push(format!("{q}.{c} AS {}, {} AS {}", hid(j), text(&format!("{q}.{c}")), key(j)));
        beside.push(format!("{d}.{}, {d}.{}", hid(j), key(j)));
        matched.push(format!("{k}.{} = {}", key(j), text(&format!("{q}.{c}"))));
    }
    let body = format!("SELECT {k}.*, {} FROM (SELECT DISTINCT {} FROM {table} AS {q}{filter}) AS {d}, {rows}", beside.join(", "), values.join(", "));
    let Some(Statement::Query(subquery)) = crate::parsed::once(&body)?.pop() else { return Ok(None) };
    let matched = matched.iter().map(|m| crate::parsed::expression(m)).collect::<Result<Vec<_>, _>>()?;
    let carried = first(&qn).then(|| {
        let names = cols.iter().map(|(_, c)| c).chain(&others).enumerate().map(|(j, c)| (crate::text::ident(c), hid(j))).collect();
        (qn.clone(), k.clone(), names)
    });
    let alias = ast::TableAlias { explicit: true, name: k, columns: vec![], at: None };
    Ok(Some(Over { rows: ast::TableFactor::Derived { lateral: false, subquery, alias: Some(alias), sample: None }, matched, carried }))
}

/// Whether an argument gives NULL whenever a column it reads is NULL (a qualified column, a literal, and signs,
/// arithmetic and casts of them, a list's length, and the series up to one), noting each column it reads; false for anything
/// else, a bare column too (whose select isn't told here).
fn strict(e: &ast::Expr, cols: &mut Vec<(ast::Ident, ast::Ident)>) -> bool {
    use ast::{BinaryOperator as B, Expr as E, UnaryOperator as U};
    match e {
        E::CompoundIdentifier(p) if p.len() == 2 => {
            cols.push((p[0].clone(), p[1].clone()));
            true
        }
        E::Value(_) => true,
        E::Nested(e) | E::Cast { expr: e, .. } | E::UnaryOp { op: U::Minus | U::Plus, expr: e } => strict(e, cols),
        E::BinaryOp { left, op: B::Plus | B::Minus | B::Multiply | B::Divide | B::Modulo, right } => strict(left, cols) && strict(right, cols),
        E::Function(ast::Function { name, args: ast::FunctionArguments::List(l), over: None, .. }) => {
            let known = last(name).is_some_and(|n| ["cardinality", "array_length", "array_lower", "array_upper", "generate_series"].contains(&n.value.to_lowercase().as_str()));
            known && plain(&l.args).is_some_and(|args| args.iter().all(|a| strict(a, cols)))
        }
        _ => false,
    }
}

/// Whether a join keeps every row of the item before it as the item's own rows would: `JOIN`, `INNER` and `CROSS JOIN`.
fn inner(o: &ast::JoinOperator) -> bool {
    matches!(o, ast::JoinOperator::Join(_) | ast::JoinOperator::Inner(_) | ast::JoinOperator::CrossJoin(_))
}

/// Whether every join after an item keeps the item's rows, NULLs and all, as `correlated` needs: an inner or cross join,
/// or a LEFT one, which keeps the item's side whole (a RIGHT or FULL join keeps rows the item's `=` would drop).
fn kept_after(joins: &[ast::Join]) -> bool {
    joins.iter().all(|j| inner(&j.join_operator) || matches!(j.join_operator, ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_)))
}

/// For each item of a FROM's join chain (its first item, then each joined one), whether no outer join pads it with NULLs:
/// a LEFT join pads its right side, a RIGHT one every item before it, a FULL one both, and a join of another kind (semi,
/// anti, APPLY, ASOF) is taken to pad them all.
fn unpadded(t: &ast::TableWithJoins) -> Vec<bool> {
    use ast::JoinOperator as J;
    let mut own = vec![true; t.joins.len() + 1];
    for (i, j) in t.joins.iter().enumerate() {
        match &j.join_operator {
            o if inner(o) => {}
            J::Left(_) | J::LeftOuter(_) => own[i + 1] = false,
            J::Right(_) | J::RightOuter(_) => own[..=i].fill(false),
            _ => own.fill(false),
        }
    }
    own
}

/// The names a select's FROM gives its items, the joins' too: the qualifiers its columns may be read by.
fn from_names(s: &ast::Select) -> Vec<String> {
    s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).flat_map(names).collect()
}

/// The plain tables of a select's FROM, by the names they give their columns (`names`), with the terms of its WHERE each
/// carries (`carriable`): where `correlated` reads an outer column's values again. Each table carries them, unless an ON
/// of its FROM item holds a query, an inner join's too: what that query answers for a value the terms left out may then
/// decide which rows a join makes, so what an outer join pads (a RIGHT one after it, by whether any of them matched), and
/// a padded row's NULLs can pass a term (`IS NULL`) that the row it stood for failed. Then only a table no outer join
/// pads (`unpadded`) carries them: every row it is in has its own values, so a row the WHERE drops for them is dropped
/// whatever an ON beside it matched. With no query in an ON, the rows the joins make don't hang on the terms, and a
/// padded row's NULLs match no distinct value (`=`), as the function's rows over NULLs are none. Another FROM item is a
/// cross product: it pads nothing of this one.
fn plain_tables(s: &ast::Select) -> Vec<(String, ast::ObjectName, Vec<ast::Expr>)> {
    let mut terms = vec![];
    if let Some(w) = &s.selection {
        crate::lateral_join::conjuncts(w, &mut terms);
    }
    let query = |e: &ast::Expr| matches!(e, ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. });
    // (whether an ON of the item holds a query: then only its unpadded tables carry terms)
    let decides = |t: &ast::TableWithJoins| t.joins.iter().any(|j| crate::walk::visit_expressions(&j.join_operator, |e| if query(e) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break());
    s.from.iter().flat_map(|t| {
        let all = !decides(t);
        std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)).zip(unpadded(t).into_iter().map(move |own| own || all))
    }).filter_map(|(f, own)| match f {
        ast::TableFactor::Table { name, alias, args: None, version: None, .. } => {
            let n = names(f).pop()?;
            let carried = terms.iter().filter(|t| own && carriable(t, &n)).cloned().collect();
            Some((n, name.clone(), carried)).filter(|_| alias.as_ref().is_none_or(|a| a.columns.is_empty()))
        }
        _ => None,
    }).collect()
}

/// Whether a WHERE term reads only `name`'s columns and can't fail on a row, so the derived table may carry it, and reads
/// the same value there as in the outer WHERE. Its columns are two-part ones of `name` (an unqualified one may be another
/// select's, and a function may be volatile, so neither is carried), its values any but a placeholder (`$1` is the
/// bind's, not the query's), and its operators ones that can't raise on a row: comparisons, AND, OR and NOT, the tests of
/// NULL, TRUE and FALSE, IN, BETWEEN and LIKE with no escape, a sign or a cast only of a value. No arithmetic: `/` and `%`
/// by a zero, `+`, `-` and `*` past the type's end raise, and a row the outer query drops by a term not carried could
/// raise here where Postgres never evaluates it (the bug this carries away). Nor a subquery or a function.
fn carriable(e: &ast::Expr, name: &str) -> bool {
    use ast::{BinaryOperator as B, Expr as E, UnaryOperator as U};
    let c = |e: &E| carriable(e, name);
    match e {
        E::CompoundIdentifier(p) => p.len() == 2 && crate::text::ident(&p[0]) == name,
        E::Value(v) => !matches!(v.value, ast::Value::Placeholder(_)),
        E::Nested(e) | E::UnaryOp { op: U::Not, expr: e } | E::IsNull(e) | E::IsNotNull(e) => c(e),
        E::IsTrue(e) | E::IsFalse(e) | E::IsNotTrue(e) | E::IsNotFalse(e) => c(e),
        E::UnaryOp { op: U::Minus | U::Plus, expr: e } | E::Cast { expr: e, .. } => matches!(**e, E::Value(_)) && c(e),
        E::BinaryOp { left, op: B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::And | B::Or, right } => c(left) && c(right),
        E::InList { expr, list, .. } => c(expr) && list.iter().all(c),
        E::Between { expr, low, high, .. } => c(expr) && c(low) && c(high),
        E::Like { expr, pattern, escape_char: None, .. } | E::ILike { expr, pattern, escape_char: None, .. } => c(expr) && c(pattern),
        _ => false,
    }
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
/// column by its bare name too (`(SELECT n * 10 AS v)`), in a select inside no other, where nothing else could have it.
/// Whether any was.
fn implicit(s: &mut ast::Select, enclosing: &[Vec<String>]) -> bool {
    let mut earlier: Vec<String> = vec![];
    let mut changed = false;
    for t in &mut s.from {
        for f in std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation)) {
            if let ast::TableFactor::Derived { lateral: lateral @ false, subquery, .. } = f {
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
    let lists: Vec<String> = match lower.as_str() {
        "unnest" => call.args.iter().map(crate::text::print).collect(),
        _ if SET_FUNCTIONS.contains(&lower.as_str()) => vec![format!("{}({})", call.name, call.args.iter().map(crate::text::print).collect::<Vec<_>>().join(", "))],
        _ => vec![],
    };
    let reads = call.args.iter().any(reads_column);
    // (unnest of several lists, without WITH ORDINALITY, is DataFusion's own UNNEST: it zips them, a column's too. Of one it
    // names the column by the list's text, which no `FROM unnest(ARRAY[1, 2]) AS x` reads)
    if lists.is_empty() || !(call.ordinality || ((reads || lower == "unnest") && lists.len() == 1)) {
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
    let body = if n == 1 && !call.ordinality {
        format!("SELECT unnest({}) AS {}", lists[0], col(0))
    } else {
        // The lists are computed once, in the FROM of the body, so the elements and their positions come from the same
        // lists; DataFusion zips the unnests of one SELECT as Postgres zips unnest's lists.
        let l = |i: usize| if n == 1 { "l".to_string() } else { format!("l{}", i + 1) };
        let mut items: Vec<String> = (0..n).map(|i| format!("unnest({}) AS {}", l(i), col(i))).collect();
        if call.ordinality {
            let ord = named(n).unwrap_or_else(|| ast::Ident::new("ordinality"));
            let at = match n {
                1 => positions(&l(0)),
                _ => numbered(&format!("greatest({})", (0..n).map(|i| format!("array_length({})", l(i))).collect::<Vec<_>>().join(", "))),
            };
            items.push(format!("{at} AS {ord}"));
        }
        format!("SELECT {} FROM (SELECT {}) AS __l", items.join(", "), (0..n).map(|i| format!("{} AS {}", lists[i], l(i))).collect::<Vec<_>>().join(", "))
    };
    let alias = match call.alias {
        Some(a) => ast::TableAlias { explicit: a.explicit, name: a.name, columns: vec![], at: None },
        None => ast::TableAlias { explicit: false, name: call.name.clone(), columns: vec![], at: None },
    };
    let mut stmts = crate::parsed::once(&body)?;
    let Some(Statement::Query(subquery)) = stmts.pop() else { return Ok(None) };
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

    #[tokio::test]
    async fn left_outputs_refused_by_name() {
        let ctx = session().await.expect("a session");
        let err = run(&ctx, "SELECT t.id, u.x FROM t LEFT JOIN LATERAL unnest(t.xs) AS u(x) ON u.x > 1").await.expect_err("refused");
        let text = err.to_string();
        assert!(text.contains("LEFT JOIN LATERAL") && text.contains("not supported"), "{text}");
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

    /// Outputs a padded row can't make NULL (a constant, arithmetic, a column of the left side) are refused by name.
    #[tokio::test]
    async fn left_computed_outputs_refused_by_name() {
        let ctx = session().await.expect("a session");
        for sql in [
            "SELECT t.id, s.one FROM t LEFT JOIN LATERAL (SELECT 1 AS one FROM unnest(t.xs) AS u(x)) s ON true",
            "SELECT t.id, s.y FROM t LEFT JOIN LATERAL (SELECT u.x + 1 AS y FROM unnest(t.xs) AS u(x)) s ON true",
            "SELECT t.id, s.m, s.x FROM t LEFT JOIN LATERAL (SELECT t.n AS m, u.x FROM unnest(t.xs) AS u(x)) s ON true",
        ] {
            let text = run(&ctx, sql).await.expect_err(sql).to_string();
            assert!(text.contains("LEFT JOIN LATERAL") && text.contains("not supported"), "{sql}: {text}");
        }
    }

    /// What `correlated` doesn't take, an argument that may not be NULL over a NULL column (`coalesce`, a list made of
    /// it), stays refused by name, in its own words: no rule's name.
    #[tokio::test]
    async fn a_set_function_over_an_outer_column_is_refused_by_name() {
        let ctx = session().await.expect("a session");
        for (sql, col) in [
            ("SELECT t.id, (SELECT count(*) FROM unnest(coalesce(t.xs, make_array(0)))) FROM t", "t.xs"),
            ("SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM unnest(make_array(t.n, 0)) e WHERE e = 2)", "t.n"),
            // (a subquery of the FROM that makes one row of the function's)
            ("SELECT t.id, (SELECT max(x.c) FROM (SELECT count(*) AS c FROM unnest(t.xs)) x) FROM t", "t.xs"),
            // (one beside a table of the outer one's name: matched to the outer row there, it read that table's rows, a wrong answer)
            ("SELECT t.id, (SELECT max(x.e + t.id) FROM (SELECT k AS e FROM generate_series(1, t.n) AS k) x JOIN t ON t.id = x.e) FROM t", "t.n"),
            // (nor is a table read again where a WITH has its name: it read the WITH's rows)
            ("SELECT t.id, (WITH t AS (SELECT 1 AS n) SELECT count(*) FROM generate_series(1, t.n) AS k) FROM t", "t.n"),
        ] {
            let err = run(&ctx, sql).await.expect_err(sql);
            let words = crate::codes::words(&err);
            assert_eq!(crate::codes::of(&err), "0A000", "{sql}");
            assert!(words.contains(col) && words.contains("aren't taken yet") && !words.contains("pondra_"), "{sql}: {words}");
        }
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
        let text = run(&ctx, "SELECT t.id, r.v FROM t LEFT JOIN LATERAL (SELECT t.n AS v WHERE t.n > 1) r ON true").await.expect_err("a LEFT one filtered").to_string();
        assert!(text.contains("LEFT JOIN LATERAL") && text.contains("not supported"), "{text}");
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
            // (other columns of the outer table read in the subquery are carried beside the rows, a NULL as a value: id 2's
            // xs is NULL, so all its one row counts; a list read at each position, as BI tools' catalog queries read one)
            ("SELECT t.id, (SELECT max(t.id * 10 + k) FROM generate_series(1, t.n) AS k) FROM t", &["1,12", "2,21", "3,33"]),
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS k WHERE t.xs IS NULL OR k > 1) FROM t", &["1,1", "2,1", "3,2"]),
            ("SELECT t.id, (SELECT string_agg(CAST(t.xs[k] AS VARCHAR), ',' ORDER BY k) FROM generate_series(1, t.n) AS k) FROM t", &["1,1,2", "2,", "3,"]),
            // (a query nested in it that names a table of its own as the outer one is named reads its own: Postgres's 4, 3, 5)
            ("SELECT t.id, (SELECT max(k) + (SELECT max(t.id) FROM t AS t WHERE t.id < 3) FROM generate_series(1, t.n) AS k) FROM t", &["1,4", "2,3", "3,5"]),
            // (a query nested in it that names the outer table under another name reads the outer table's columns: its `t.id`
            // is the outer row's, carried beside the rows, so the EXISTS plans as Postgres answers)
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS k WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id + k)) FROM t", &["1,2", "2,1", "3,0"]),
            // (a LEFT join after the function keeps its rows with NULLs, so the rewrite is right; the outer WHERE's own terms are carried,
            // so the division runs over the rows the WHERE keeps only, as Postgres evaluates it)
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) LEFT JOIN t AS u ON u.id = g.v + 1) FROM t", &["1,2", "2,1", "3,3"]),
            ("SELECT t.id, (SELECT count(*) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t WHERE t.n <> 1", &["1,6", "3,3"]),
            ("SELECT t.id, (SELECT max(t.id * 10 + k) FROM generate_series(1, 6 / (t.n - 1)) AS k) FROM t WHERE t.id IN (1, 3) AND NOT t.n = 1", &["1,16", "3,33"]),
            // (an outer join beside it with no query in its ON: the terms are carried whether the table is padded or not,
            // the preserved side, the padded one and a RIGHT join's preserved right side alike: 12-19 audit M5)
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
        ] {
            assert_eq!(run(&ctx, sql).await.expect(sql), rows(want), "{sql}");
        }
    }

    /// Where an ON of a FROM item holds a query, only a table no outer join pads carries the WHERE's terms (`plain_tables`):
    /// that query's answer for a value the terms left out could decide what is padded.
    #[test]
    fn an_ons_query_leaves_a_padded_table_without_terms() {
        let carried = |sql: &str| {
            let Some(Statement::Query(q)) = Parser::parse_sql(&GenericDialect {}, sql).expect("parses").pop() else { panic!("{sql}") };
            let ast::SetExpr::Select(s) = *q.body else { panic!("{sql}") };
            plain_tables(&s).into_iter().map(|(n, _, terms)| format!("{n}:{}", terms.len())).collect::<Vec<_>>()
        };
        let on = "(SELECT count(*) FROM generate_series(1, t.n)) > 0";
        assert_eq!(carried(&format!("SELECT 1 FROM t LEFT JOIN u ON {on} WHERE t.n <> 1 AND u.m <> 1")), ["t:1", "u:0"]);
        assert_eq!(carried(&format!("SELECT 1 FROM t RIGHT JOIN u ON {on} WHERE t.n <> 1 AND u.m <> 1")), ["t:0", "u:1"]);
        assert_eq!(carried(&format!("SELECT 1 FROM t FULL JOIN u ON {on} WHERE t.n <> 1 AND u.m <> 1")), ["t:0", "u:0"]);
        assert_eq!(carried(&format!("SELECT 1 FROM t JOIN u ON {on}, v LEFT JOIN w ON true WHERE t.n <> 1 AND u.m <> 1 AND w.k <> 1")), ["t:1", "u:1", "v:0", "w:1"]);
        // (an inner join's ON decides too: which rows it makes decides what a RIGHT join after it pads: L3's review)
        assert_eq!(carried(&format!("SELECT 1 FROM t JOIN u ON {on} RIGHT JOIN w ON true WHERE t.n <> 1 AND u.m <> 1 AND w.k <> 1")), ["t:0", "u:0", "w:1"]);
        assert_eq!(carried("SELECT 1 FROM t FULL JOIN u ON t.n = u.m WHERE t.n <> 1 AND u.m <> 1"), ["t:1", "u:1"]);
    }

    /// A query in an inner join's ON decides which rows it makes, and so what a RIGHT join after it pads: the padded table
    /// carries no terms, so the ON's count over each `t.n` is its own, the join makes none, and every `w` row is padded and
    /// kept (Postgres's three rows; L3's review of #1902). Planned or refused, never fewer rows.
    #[tokio::test]
    async fn a_query_in_an_inner_on_before_a_right_join_leaves_the_padded_rows() {
        let ctx = session().await.expect("a session");
        let sql = "SELECT w.id FROM t JOIN t AS u ON (SELECT count(*) FROM generate_series(1, t.n) AS k) = 0 RIGHT JOIN t AS w ON true WHERE t.n IS NULL OR t.n <> 2";
        if let Ok(got) = run(&ctx, sql).await {
            assert_eq!(got, rows(&["1", "2", "3"]), "{sql}");
        }
    }

    /// A RIGHT or FULL join after a function over an outer column keeps rows with NULLs on the function's side, which the
    /// rewrite's `=` would drop, so the item is left as written: DataFusion refuses it, or it answers as Postgres does.
    #[tokio::test]
    async fn a_right_or_full_join_after_the_function_is_refused_not_miscounted() {
        let ctx = session().await.expect("a session");
        for sql in [
            "SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) RIGHT JOIN t AS u ON u.id = g.v) FROM t",
            "SELECT t.id, (SELECT count(*) FROM generate_series(1, t.n) AS g(v) FULL JOIN t AS u ON u.id = g.v) FROM t",
        ] {
            if let Ok(got) = run(&ctx, sql).await {
                assert_eq!(got, rows(&["1,3", "2,3", "3,3"]), "{sql}");
            }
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
