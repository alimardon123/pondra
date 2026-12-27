//! Five of DataFusion's logical rules mix up what they shouldn't, and answered wrongly without a sign. Each is wrapped
//! here (`optimize::rules`), so that it meets the plan without what it mixes up, and every other plan as it was.
//!
//! `CrossJoins`: `eliminate_cross_join` gathers the inner joins under a filter, their keys and the filter's own `=`s into
//! one set of keys, and gives every join it makes of them the topmost join's word on NULLs. A join whose NULLs match (`IS
//! NOT DISTINCT FROM`, `<=>`, and those `frugal` makes) beside a plain `=` then matched the other's NULLs too, or neither's:
//! `t x JOIN t y ON x.k IS NOT DISTINCT FROM y.k WHERE x.v = y.v` paired the rows whose `v` is NULL, and a DELETE by
//! such a query took rows it must not (12-22). Those joins are set aside while the rule runs, and it runs on each of
//! their sides by itself. The rule also joins the tables it gathered in an order of its own, and a key read from two of
//! them (`d JOIN (r JOIN c ON r.k = c.k) ON d.m = c.m AND d.k = COALESCE(r.k, c.k)`, as a chain of FULL joins `USING (k)` has)
//! is no join's key once one of the two is joined with a third: it was dropped, and rows it refuses were answered
//! (12-22). Such a key is a filter of its join then, which the rule keeps.
//!
//! `Equals`: `extract_equijoin_predicate` makes a key of each `=` in a join's filter. A join whose NULLs match keeps that word
//! for all its keys, so an `=` that comes down to it from a WHERE, a pass after its own keys were made, matched NULLs too:
//! the same query went wrong here as well. Such an `=` still becomes a key, and its left side is asked to be no NULL.
//!
//! `Leaves`: `push_down_leaf_projections` works a struct's field, a map's key or a JSON path out beside the scan, so that a
//! file's other fields aren't read. Into a UNION ALL it hands each side the new column, last where the side ends in a
//! projection and first where it doesn't, and a union pairs its sides' columns by place: `SELECT s['a'], x` over two such
//! sides gave `x` from `s.a`. A table with rows in files and in its log is such a union, and so is one a transaction
//! wrote. After the rule, each side gives its columns in the first one's order again. A union whose sides name their
//! columns otherwise, where a name can't say which column is which, is set aside. And where the step below gives two
//! columns of one name, the rule fails; it only saves work, so the plan goes on without it there.
//! On its way down it goes through a subquery's select list, where the column is a value worked out: the path of
//! `coalesce(q.doc, '{"k": "none"}')`. That one it took on below what the subquery reads too: under a LEFT JOIN, whose row
//! without a match then gave NULL for `none`; under a filter, `10 / x` for the rows it leaves out (12-26). Such a value stays
//! at that select list (`stays`), and only a field, key or path of a column goes further. And a list that works a column out under
//! the name it had below (`SELECT price * 2 AS price, doc`), or takes one of two columns of a name (`SELECT b.id, a.doc FROM a LEFT
//! JOIN b …`), was dropped once a path was moved below it, so `price` was read as it was before, and `id` was `a`'s (12-26): the rule
//! sees another name there, and stops above such a list where it drops one further down (`telling`). Nor does one go into a
//! WITH query named twice, whose rows both read: each found the other's columns there. And what the rule makes of a select
//! list may give its columns in another order, where a join over it reads them by place: a view joined by a path of its
//! document lost the column beside it (`No field named v.id`). They are given in the order they had.
//!
//! `Sides`: `propagate_empty_relation` takes a union with one side that has rows for that side, under the union's own names. It
//! read the side's columns by those bare names, where a side that is a join has several of one: a filter over
//! `SELECT x.a, y.b FROM s x JOIN r y …` that named `b` then went down to `x.b` (12-26). Each is read by its place, as a union's are.
//!
//! `Compared`: `rewrite_set_comparison` makes `EXISTS` of `pay >= ALL (SELECT pay FROM p)`, the outer row's column beside the
//! subquery's in one filter. In a query of `p` itself the two have one name, so the join made of the EXISTS read both
//! from the subquery: each row was compared with itself, and every one was the highest (12-22). The subquery's column is
//! given a name of its own first, which nothing else in a plan has. The rule also let an expression's name go with the
//! comparison in it, and the step over a select list, a GROUP BY or a FILTER then found no such column: it keeps it.
use crate::optimize::{any_expr, any_in, any_step, expr_up, exprs_mapped, plans_down, plans_typed, plans_up};
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DFSchemaRef, JoinType, NullEquality, Result};
use datafusion::logical_expr::expr::Alias;
use datafusion::logical_expr::{EmptyRelation, Expr, ExpressionPlacement, ExprSchemable, LogicalPlan, Projection};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// `run` over `plan` without the steps `picks` names (`Picks`), and on each of their sides by itself.
fn around(plan: LogicalPlan, picks: Picks, run: Run<'_>) -> Result<Transformed<LogicalPlan>> {
    if !any_step(&plan, &mut |p| picks(p)) {
        return run(plan);
    }
    without(plan, picks, run, &|step| crate::optimize::inputs_mapped(step, &mut |side| around(side, picks, run)))
}

/// `run` over `plan` without the topmost steps `picks` names, each left an empty step of its own schema in its place, by
/// which it is found again (a schema made for it alone), and `then` over each of them.
fn without(plan: LogicalPlan, picks: Picks, run: Run<'_>, then: Run<'_>) -> Result<Transformed<LogicalPlan>> {
    let mut held: Vec<(DFSchemaRef, LogicalPlan, bool)> = vec![]; // (whether it is back in its place)
    let rest = plans_down(plan, &mut |p| {
        if !picks(&p) {
            return Ok(Transformed::no(p));
        }
        let schema: DFSchemaRef = Arc::new(p.schema().as_ref().clone());
        held.push((schema.clone(), p, false));
        Ok(Transformed::new(LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema }), true, TreeNodeRecursion::Jump))
    })?;
    let mut out = run(rest.data)?;
    for (_, step, _) in &mut held {
        let done = then(std::mem::take(step))?;
        out.transformed |= done.transformed;
        *step = done.data;
    }
    let back = plans_down(out.data, &mut |p| {
        let at = match &p {
            LogicalPlan::EmptyRelation(e) => held.iter_mut().find(|(s, ..)| Arc::ptr_eq(s, &e.schema)),
            _ => None,
        };
        Ok(match at {
            // (more than once where the rule wrote an expression with a subquery in two places)
            Some((_, step, back)) => {
                *back = true;
                Transformed::new(step.clone(), true, TreeNodeRecursion::Jump)
            }
            None => Transformed::no(p),
        })
    })?;
    match held.iter().all(|(.., back)| *back) {
        true => Ok(Transformed::new_transformed(back.data, out.transformed)),
        false => datafusion::common::internal_err!("a step set aside has no place in the plan any more"),
    }
}

/// Which steps of a plan are set aside, and a rule over the rest of it.
type Picks = fn(&LogicalPlan) -> bool;
type Run<'a> = &'a dyn Fn(LogicalPlan) -> Result<Transformed<LogicalPlan>>;

/// `eliminate_cross_join`, each inner join whose NULLs match set aside (the module's doc).
#[derive(Debug)]
pub(crate) struct CrossJoins(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for CrossJoins {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        // (one with no key: its word is of nothing, and the rule would give it to the keys of the joins under it)
        let plan = match any_step(&plan, &mut |p| nulls_match(p) == Some(false)) {
            true => plans_down(plan, &mut |p| Ok(match p {
                LogicalPlan::Join(mut j) if j.on.is_empty() && j.null_equality == NullEquality::NullEqualsNull => {
                    j.null_equality = NullEquality::NullEqualsNothing;
                    Transformed::yes(LogicalPlan::Join(j))
                }
                p => Transformed::no(p),
            }))?.data,
            false => plan,
        };
        around(plan, |p| nulls_match(p) == Some(true), &|p| {
            let keys = keys_of_two(&p);
            if keys.is_empty() {
                return self.0.rewrite(p, config);
            }
            let out = self.0.rewrite(p.clone(), config)?;
            let mut kept = keys_of_two(&out.data);
            let lost: Vec<_> = keys.into_iter().filter(|(l, r)| match kept.iter().position(|(a, b)| (a, b) == (l, r) || (b, a) == (l, r)) {
                Some(at) => { kept.swap_remove(at); false }
                None => true,
            }).collect();
            if lost.is_empty() {
                return Ok(out);
            }
            let filtered = plans_down(p, &mut |p| Ok(match p {
                LogicalPlan::Join(mut j) if j.join_type == JoinType::Inner && j.on.iter().any(|key| lost.contains(key)) => {
                    let (gone, on): (Vec<_>, Vec<_>) = std::mem::take(&mut j.on).into_iter().partition(|key| lost.contains(key));
                    j.on = on;
                    j.filter = gone.into_iter().map(|(l, r)| l.eq(r)).chain(j.filter.take()).reduce(Expr::and);
                    Transformed::yes(LogicalPlan::Join(j))
                }
                p => Transformed::no(p),
            }))?;
            self.0.rewrite(filtered.data, config)
        })
    }
}

/// The keys of `plan`'s inner joins of which a side is worked out of two columns or more.
fn keys_of_two(plan: &LogicalPlan) -> Vec<(Expr, Expr)> {
    let of_two = |e: &Expr| !matches!(e, Expr::Column(_)) && e.column_refs().len() > 1;
    let mut keys = vec![];
    any_step(plan, &mut |p| {
        if let LogicalPlan::Join(j) = p {
            if j.join_type == JoinType::Inner {
                keys.extend(j.on.iter().filter(|(l, r)| of_two(l) || of_two(r)).cloned());
            }
        }
        false
    });
    keys
}

/// Of an inner join whose NULL keys match each other, whether it has keys.
fn nulls_match(p: &LogicalPlan) -> Option<bool> {
    match p {
        LogicalPlan::Join(j) if j.join_type == JoinType::Inner && j.null_equality == NullEquality::NullEqualsNull => Some(!j.on.is_empty()),
        _ => None,
    }
}

/// `extract_equijoin_predicate`, an `=` it makes a key of beside keys whose NULLs match still true of no NULL (the module's doc).
#[derive(Debug)]
pub(crate) struct Equals(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Equals {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(mut j) = plan else { return self.0.rewrite(plan, config) };
        if j.null_equality == NullEquality::NullEqualsNothing || j.filter.is_none() {
            return self.0.rewrite(LogicalPlan::Join(j), config);
        }
        let held = j.on.len();
        if held == 0 {
            j.null_equality = NullEquality::NullEqualsNothing; // (no key, so the word is of nothing: the rule gives its own)
            return self.0.rewrite(LogicalPlan::Join(j), config);
        }
        let mut out = self.0.rewrite(LogicalPlan::Join(j), config)?;
        if let LogicalPlan::Join(j) = &mut out.data {
            for (l, r) in &j.on[held..] {
                if l.nullable(j.left.schema())? && r.nullable(j.right.schema())? {
                    let some = l.clone().is_not_null();
                    j.filter = Some(j.filter.take().map_or(some.clone(), |f| f.and(some)));
                }
            }
        }
        Ok(out)
    }
}

/// `push_down_leaf_projections`, no value worked out on the way moved below the step its rows come from, and each union's
/// sides in one order again after it (the module's doc). It takes the whole
/// plan, and goes down it as the optimizer takes DataFusion's rule down one: a side is taken by itself too, and given
/// its columns in another order there, so the unions are looked at once it is done.
#[derive(Debug)]
pub(crate) struct Leaves(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Leaves {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        around(plan, |p| named_apart(p) || crate::named_once::is_once(p), &|p| {
            let before = any_step(&p, &mut |p| matches!(p, LogicalPlan::Union(_))).then(|| p.clone());
            let out = plans_down(p, &mut |p| match &p {
                // (it only saves work: where it fails, over two columns of one name in the step below, the step stays as it was)
                LogicalPlan::Projection(x) if moves(x) => Ok(self.moved(p.clone(), config).unwrap_or_else(|_| Transformed::no(p))),
                _ => Ok(Transformed::no(p)),
            })?;
            match before {
                // (a union whose sides can't be put in one order: the plan as it was, as above)
                Some(before) if out.transformed => Ok(plans_typed(out.data, &mut in_one_order).map_or_else(|_| Transformed::no(before), |p| Transformed::yes(p.data))),
                _ => Ok(out),
            }
        })
    }
}

impl Leaves {
    /// A select list with what the rule takes out of it moved down, its columns the ones it had, in their order; an error where
    /// the rule makes others of them.
    fn moved(&self, p: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let out = self.further(p.clone(), config)?;
        if !out.transformed {
            return Ok(out);
        }
        match as_it_was(out.data, &p) {
            Some(out) => Ok(Transformed::yes(out)),
            None => datafusion::common::internal_err!("the rule gave a column another value"),
        }
    }

    /// `moved`, its columns as the rule leaves them.
    fn further(&self, p: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let run = |p| self.0.rewrite(p, config);
        let LogicalPlan::Projection(list) = &p else { return run(p) };
        let stay: Vec<bool> = list.expr.iter().map(stays).collect();
        if stay.contains(&true) {
            return self.hiding(list, &stay, config);
        }
        let out = run(p.clone())?;
        if !out.transformed {
            return Ok(out);
        }
        let (now, was) = (depths(&out.data), depths(&p));
        let deep = now.into_iter().any(|(name, d)| d > was.get(&name).copied().unwrap_or(0));
        let (dropped, tell) = (as_it_was(out.data.clone(), &p).is_none(), telling(list));
        if dropped && tell.contains(&true) {
            return self.hiding(list, &tell, config);
        }
        let picks: Picks = match (deep, dropped) {
            (false, false) => return Ok(out),
            // (no further than the select lists over the first step that has rows of its own)
            (true, false) => |p| !between(p),
            // (nor below a list that the rule dropped on its way)
            (false, true) => tells,
            (true, true) => |p| !between(p) || tells(p),
        };
        without(p, picks, &run, &|step| Ok(Transformed::no(step)))
    }

    /// `further`, the items that `hides` names going by names the rule doesn't know while it moves the rest.
    fn hiding(&self, list: &Projection, hides: &[bool], config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let hidden = list.expr.iter().zip(hides).enumerate().map(|(i, (e, hides))| match hides {
            true => e.clone().unalias().alias(format!("__pondra_stays{i}")),
            false => e.clone(),
        }).collect();
        let out = self.further(LogicalPlan::Projection(Projection::try_new(hidden, list.input.clone())?), config)?;
        Ok(match out.data {
            LogicalPlan::Projection(rest) if out.transformed && rest.expr.len() == list.expr.len() => {
                let named = rest.expr.into_iter().zip(hides).zip(&list.expr).zip(list.schema.iter()).map(|(((e, hides), was), (q, f))| match (hides, was, e.clone().unalias()) {
                    (true, Expr::Alias(a), e) => Expr::Alias(Alias { expr: Box::new(e), ..a.clone() }),
                    (true, _, Expr::Column(c)) if c.relation.as_ref() == q && c.name == *f.name() => Expr::Column(c),
                    (true, _, e) => e.alias_qualified(q.cloned(), f.name()),
                    _ => e,
                }).collect();
                Transformed::yes(LogicalPlan::Projection(Projection::try_new(named, rest.input)?))
            }
            _ => Transformed::no(LogicalPlan::Projection(list.clone())),
        })
    }
}

/// The name under which the rule took `e` out of an expression.
fn taken(e: &Expr) -> Option<&str> {
    match e {
        Expr::Alias(a) if a.name.starts_with("__datafusion_extracted") => Some(&a.name),
        _ => None,
    }
}

/// Whether `e` is a value the rule took out which is more than a field, a key or a path of a column by now.
fn stays(e: &Expr) -> bool {
    let Expr::Alias(a) = e else { return false };
    taken(e).is_some() && !matches!(a.expr.placement(), ExpressionPlacement::MoveTowardsLeafNodes | ExpressionPlacement::Column)
}

/// Which items of a select list say what value their name has: below the list the name is another value's (`price * 2 AS price`), or
/// two columns' (`b.id` of a join of `a` and `b`). DataFusion's rule tells a list from the step it moved the fields into by
/// the names of their columns alone, and drops the list where they are the same: the name was the other value's then, without a word.
fn telling(list: &Projection) -> Vec<bool> {
    let mut there: HashMap<&str, usize> = HashMap::new();
    list.input.schema().fields().iter().for_each(|f| *there.entry(f.name()).or_default() += 1);
    let tells = |e: &Expr, name: &str| match there.get(name) {
        None => false,
        Some(1) => !matches!(e, Expr::Column(_)) && taken(e).is_none(),
        Some(_) => taken(e).is_none(),
    };
    list.expr.iter().zip(list.schema.fields()).map(|(e, f)| tells(e, f.name())).collect()
}

/// Whether `p` is a select list with an item that is `telling`.
fn tells(p: &LogicalPlan) -> bool { matches!(p, LogicalPlan::Projection(list) if telling(list).contains(&true)) }

/// What the rule made of `p`, giving `p`'s columns in their order; None where one has another value by now (`same_values`), or is asked
/// of a union by a table's name (`nameless`).
fn as_it_was(out: LogicalPlan, p: &LogicalPlan) -> Option<LogicalPlan> {
    let was = p.schema();
    let out = if names(out.schema()).eq(names(was)) { out } else { in_order(out, was).ok()? };
    let bare = matches!(out, LogicalPlan::Union(_)) && was.iter().any(|(table, _)| table.is_some());
    let union = any_step(&out, &mut |p| matches!(p, LogicalPlan::Union(_)));
    (!bare && !(union && any_step(&out, &mut nameless)) && crate::same_values::same_values(p, &out)).then_some(out)
}

/// Whether `p` asks a union for a column by a table's name, which a union gives none of: one given more columns by the rule takes its
/// first side's names, and names them all anew, without a table, as soon as one of them is dropped again. The union is the step it
/// reads, or is under steps that hand their rows' columns on: a join of it with a third table (12-27).
/// (`rules_of_change::delta` names a union's columns by table in a list over it; a statement's SQL can't.)
fn nameless(p: &LogicalPlan) -> bool {
    p.expressions().iter().any(|e| e.column_refs().into_iter().any(|c| c.relation.is_some() && p.inputs().into_iter().any(|i| from_union(i, c))))
}

/// Whether `c` of `p`'s columns is a union's, through the steps that hand on what they read.
fn from_union(p: &LogicalPlan, c: &Column) -> bool {
    match p {
        LogicalPlan::Union(_) => true,
        LogicalPlan::Join(_) | LogicalPlan::Filter(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Repartition(_) | LogicalPlan::Window(_) | LogicalPlan::Distinct(_) => {
            p.inputs().into_iter().any(|i| i.schema().has_column(c) && from_union(i, c))
        }
        _ => false,
    }
}

/// A select list or a name: the rows of what it reads, each as it came.
fn between(p: &LogicalPlan) -> bool { matches!(p, LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_)) }

/// How many steps with rows of their own stand over each value that `stays`, by its name.
fn depths(plan: &LogicalPlan) -> HashMap<String, usize> {
    fn below(p: &LogicalPlan, depth: usize, found: &mut HashMap<String, usize>) {
        if let LogicalPlan::Projection(list) = p {
            for name in list.expr.iter().filter(|e| stays(e)).filter_map(taken) {
                let at = found.entry(name.to_string()).or_default();
                *at = depth.max(*at);
            }
        }
        let depth = depth + usize::from(!between(p));
        p.inputs().into_iter().for_each(|p| below(p, depth, found));
    }
    let mut found = HashMap::new();
    below(plan, 0, &mut found);
    found
}

/// Whether the rule finds something to move in `p`: a field, key or path read, or one it moved here before (its own look).
fn moves(p: &Projection) -> bool {
    p.expr.iter().any(|e| taken(e).is_some() || any_in(e, &mut |x| x.placement() == ExpressionPlacement::MoveTowardsLeafNodes))
}

/// Whether `p` is a union a side of which gives its columns under other names than the union's, or in another order, or
/// which gives two of one name.
fn named_apart(p: &LogicalPlan) -> bool {
    let LogicalPlan::Union(u) = p else { return false };
    let mut seen = HashSet::new();
    !names(&u.schema).all(|n| seen.insert(n)) || u.inputs.iter().any(|i| !names(i.schema()).eq(names(&u.schema)))
}

/// The names of a step's columns, in their order.
fn names(s: &DFSchema) -> impl Iterator<Item = &str> + Clone { s.fields().iter().map(|f| f.name().as_str()) }

/// A union whose sides give the same columns in several orders gives them in its first side's, which is its own. And its column may be
/// NULL where any side's may: one the rule gave more columns has its first side's word on that (`coalesce(q.j, '{}')` over a union
/// whose first side has no NULL was then planned as `q.j`, 12-26).
fn in_one_order(p: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Union(mut u) = p else { return Ok(Transformed::no(p)) };
    let mut moved = false;
    for i in 1..u.inputs.len() {
        let (first, side) = (u.inputs[0].schema(), u.inputs[i].schema());
        if names(side).eq(names(first)) {
            continue;
        }
        let ordered = in_order(u.inputs[i].as_ref().clone(), first)?;
        u.inputs[i] = Arc::new(ordered);
        moved = true;
    }
    let null = |i: usize| u.inputs.iter().any(|side| side.schema().field(i).is_nullable());
    if u.schema.fields().iter().enumerate().any(|(i, f)| !f.is_nullable() && null(i)) {
        let columns = u.schema.iter().enumerate().map(|(i, (of, f))| (of.cloned(), Arc::new(f.as_ref().clone().with_nullable(f.is_nullable() || null(i)))));
        u.schema = Arc::new(DFSchema::new_with_metadata(columns.collect(), u.schema.metadata().clone())?);
        moved = true;
    }
    Ok(Transformed::new_transformed(LogicalPlan::Union(u), moved))
}

/// `p` giving the columns of `wanted`, in that order: each by its table and name where `p` has it so, else by its name alone.
fn in_order(p: LogicalPlan, wanted: &DFSchema) -> Result<LogicalPlan> {
    let has = p.schema();
    let column = |(of, f): (Option<&datafusion::common::TableReference>, &Arc<datafusion::arrow::datatypes::Field>)| {
        let at = of.and_then(|of| has.index_of_column_by_name(Some(of), f.name())).or_else(|| has.index_of_column_by_name(None, f.name()));
        match at {
            Some(at) => Ok(Expr::Column(Column::from(has.qualified_field(at)))),
            None => datafusion::common::internal_err!("no column {} among {}", f.name(), names(has).collect::<Vec<_>>().join(", ")),
        }
    };
    let ordered = wanted.iter().map(column).collect::<Result<Vec<_>>>()?;
    Ok(LogicalPlan::Projection(Projection::try_new(ordered, Arc::new(p))?))
}

/// `propagate_empty_relation`, a union's one side with rows read by its columns' places (the module's doc).
#[derive(Debug)]
pub(crate) struct Sides(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Sides {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Union(u) = &plan {
            let mut left = u.inputs.iter().filter(|i| !matches!(i.as_ref(), LogicalPlan::EmptyRelation(e) if !e.produce_one_row));
            if let (Some(side), None) = (left.next(), left.next()) {
                if side.schema() == &u.schema {
                    return Ok(Transformed::yes(side.as_ref().clone()));
                }
                let columns = side.schema().iter().zip(u.schema.iter()).map(|(own, (of, f))| Expr::Column(Column::from(own)).alias_qualified(of.cloned(), f.name()));
                return Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new_with_schema(columns.collect(), side.clone(), u.schema.clone())?)));
            }
        }
        self.0.rewrite(plan, config)
    }
}

/// `rewrite_set_comparison`, the subquery's column under a name of its own and each expression's name kept (the module's doc).
#[derive(Debug)]
pub(crate) struct Compared(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Compared {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        if !any_step(&plan, &mut |p| any_expr(p, &mut compares)) {
            return Ok(Transformed::no(plan)); // (the rule would walk and build the whole plan to change nothing)
        }
        let plan = plans_up(plan, &mut |p| {
            // (the steps whose columns are named by their expressions)
            let names = matches!(p, LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_));
            exprs_mapped(p, &mut |e| {
                if !any_in(&e, &mut compares) {
                    return Ok(Transformed::no(e));
                }
                let name = e.schema_name().to_string();
                let e = expr_up(e, &mut set_apart)?.data;
                Ok(Transformed::yes(if names && !matches!(e, Expr::Alias(_) | Expr::GroupingSet(_)) { e.alias(name) } else { e }))
            })
        })?;
        self.0.rewrite(plan, config)
    }
}

/// `x >= ALL (SELECT …)`, `x = ANY (SELECT …)`.
fn compares(e: &Expr) -> bool { matches!(e, Expr::SetComparison(_)) }

/// The column a comparison's subquery gives, as `__pondra_compared`.
fn set_apart(e: Expr) -> Result<Transformed<Expr>> {
    let Expr::SetComparison(mut c) = e else { return Ok(Transformed::no(e)) };
    if c.subquery.subquery.schema().fields().is_empty() {
        return Ok(Transformed::no(Expr::SetComparison(c))); // (the rule says what it wants)
    }
    let column = Expr::Column(Column::from(c.subquery.subquery.schema().qualified_field(0))).alias("__pondra_compared");
    c.subquery.subquery = Arc::new(LogicalPlan::Projection(Projection::try_new(vec![column], c.subquery.subquery.clone())?));
    Ok(Transformed::yes(Expr::SetComparison(c)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::TreeNode;
    use datafusion::common::JoinConstraint;
    use datafusion::logical_expr::logical_plan::builder::table_scan;
    use datafusion::logical_expr::{Join, LogicalPlanBuilder};
    use datafusion::optimizer::OptimizerContext;
    use datafusion::prelude::{col, lit};

    fn scan(name: &str, columns: &[&str]) -> Arc<LogicalPlan> {
        let schema = Schema::new(columns.iter().map(|c| Field::new(*c, DataType::Int64, true)).collect::<Vec<_>>());
        Arc::new(table_scan(Some(name), &schema, None).unwrap().build().unwrap())
    }

    /// A join with no key says nothing of NULLs, whatever word it carries: the keys that a filter's `=`s become match none.
    #[test]
    fn a_join_without_keys_gives_its_word_to_none() {
        let join = |l, r| Arc::new(LogicalPlan::Join(Join::try_new(l, r, vec![], None, JoinType::Inner, JoinConstraint::On, NullEquality::NullEqualsNull, false).unwrap()));
        let three = join(join(scan("x", &["a"]), scan("y", &["a"])), scan("z", &["a"]));
        let wanted = col("x.a").eq(col("y.a")).and(col("y.a").eq(col("z.a")));
        let plan = LogicalPlanBuilder::from(three.as_ref().clone()).filter(wanted).unwrap().build().unwrap();
        let rule = CrossJoins(Arc::new(datafusion::optimizer::eliminate_cross_join::EliminateCrossJoin::new()));
        let out = rule.rewrite(plan, &OptimizerContext::new()).unwrap().data;
        let mut keyed = 0;
        out.apply(|p| {
            if let LogicalPlan::Join(j) = p {
                assert_eq!((j.on.len(), j.null_equality), (1, NullEquality::NullEqualsNothing), "{out}");
                keyed += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        }).unwrap();
        assert_eq!(keyed, 2, "{out}");
    }

    /// A key read from two of the tables joined is still asked for, whichever order the rule joins them in: `d` is joined
    /// with `c` first here, by `m`, so no join has `r` and `c` on one side for the key.
    #[test]
    fn a_key_of_two_tables_is_kept() {
        let join = |l: Arc<LogicalPlan>, r: Arc<LogicalPlan>, on| Arc::new(LogicalPlan::Join(Join::try_new(l, r, on, None, JoinType::Inner, JoinConstraint::On, NullEquality::NullEqualsNothing, false).unwrap()));
        let of_both = col("r.k") + col("c.k");
        let plan = join(scan("d", &["m", "k"]), join(scan("r", &["k"]), scan("c", &["k", "m"]), vec![(col("r.k"), col("c.k"))]), vec![(col("d.m"), col("c.m")), (col("d.k"), of_both.clone())]);
        let rule = CrossJoins(Arc::new(datafusion::optimizer::eliminate_cross_join::EliminateCrossJoin::new()));
        let out = rule.rewrite(plan.as_ref().clone(), &OptimizerContext::new()).unwrap().data;
        let asked = any_step(&out, &mut |p| any_expr(p, &mut |e| *e == of_both));
        assert!(asked, "{out}");
        // (where the two are joined first, it is a key as it was)
        let plan = join(join(scan("r", &["k"]), scan("c", &["k", "m"]), vec![(col("r.k"), col("c.k"))]), scan("d", &["m", "k"]), vec![(of_both, col("d.k"))]);
        let out = rule.rewrite(plan.as_ref().clone(), &OptimizerContext::new()).unwrap().data;
        assert_eq!(keys_of_two(&out).len(), 1, "{out}");
    }

    /// A union's one side with rows is read by its columns' places: `b`, which both of its tables have, is the second one's.
    #[test]
    fn a_unions_one_side_is_read_by_its_columns_places() {
        let side = LogicalPlanBuilder::from(scan("x", &["a", "b"]).as_ref().clone()).cross_join(scan("y", &["a", "b"]).as_ref().clone()).unwrap().project([col("x.a"), col("y.b")]).unwrap().build().unwrap();
        let none = LogicalPlanBuilder::from(scan("t", &["a", "b"]).as_ref().clone()).filter(lit(false)).unwrap().build().unwrap();
        let none = LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema: none.schema().clone() });
        let plan = LogicalPlanBuilder::from(none).union(side).unwrap().build().unwrap();
        let rule = Sides(Arc::new(datafusion::optimizer::propagate_empty_relation::PropagateEmptyRelation::new()));
        let out = rule.rewrite(plan.clone(), &OptimizerContext::new()).unwrap().data;
        let LogicalPlan::Projection(p) = &out else { panic!("{out}") };
        assert_eq!((p.expr.iter().map(|e| e.clone().unalias()).collect::<Vec<_>>(), &p.schema), (vec![col("x.a"), col("y.b")], plan.schema()));
    }

    /// A union's side left without a column the first one has: the plan goes on as it was, and answers.
    #[test]
    fn a_union_that_cant_be_put_in_order_stays_as_it_was() {
        /// Gives a union whose second side lacks a column, as a rule of a later DataFusion might.
        #[derive(Debug)]
        struct Lopsided;
        impl OptimizerRule for Lopsided {
            fn name(&self) -> &str { "lopsided" }
            fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
                Ok(plan.transform_down(|p| Ok(match p {
                    LogicalPlan::Union(mut u) => {
                        u.inputs[1] = scan("t", &["b", "c"]);
                        Transformed::yes(LogicalPlan::Union(u))
                    }
                    p => Transformed::no(p),
                }))?)
            }
        }
        let two = LogicalPlanBuilder::from(scan("t", &["a", "b"]).as_ref().clone()).union(scan("t", &["a", "b"]).as_ref().clone()).unwrap();
        let plan = two.project([lit(1).alias("__datafusion_extracted_1"), col("a")]).unwrap().build().unwrap();
        let out = Leaves(Arc::new(Lopsided)).rewrite(plan.clone(), &OptimizerContext::new()).unwrap();
        assert!(!out.transformed);
        assert_eq!(out.data, plan);
    }

    /// A field of a value that a subquery works out stays there, whatever its rows come from, and a field of a column beside it
    /// still goes down; DataFusion's own session answers all but the last otherwise: the day it gives these, `moved` can go.
    #[tokio::test]
    async fn a_field_of_a_value_worked_out_stays_at_its_select_list() {
        use datafusion::arrow::util::display::array_value_to_string;
        use datafusion::prelude::{SessionConfig, SessionContext};
        let of = |rows: Vec<datafusion::arrow::record_batch::RecordBatch>| {
            rows.iter().flat_map(|b| (0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(","))).collect::<Vec<_>>()
        };
        let (ours, theirs) = (crate::engine::session(SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default())), SessionContext::new());
        for ctx in [&ours, &theirs] {
            for sql in [
                "CREATE TABLE d AS SELECT column1 AS id, column2 AS x FROM (VALUES (1, 0), (2, 5), (3, 2)) v",
                "CREATE TABLE q AS SELECT column1 AS id, named_struct('a', column2) AS s, named_struct('a', column2 + 1, 'b', 0) AS o FROM (VALUES (1, 7), (2, 8)) v",
            ] {
                ctx.sql(sql).await.unwrap().collect().await.unwrap();
            }
        }
        for (sql, want) in [
            ("SELECT id, get_field(s, 'a') FROM (SELECT d.id, coalesce(q.s, named_struct('a', 9)) AS s FROM d LEFT JOIN q ON q.id = d.id) z ORDER BY 1", &["1,7", "2,8", "3,9"][..]),
            ("SELECT id, get_field(s, 'a'), get_field(o, 'a') FROM (SELECT d.id, coalesce(q.s, named_struct('a', 9)) AS s, q.o FROM d LEFT JOIN q ON q.id = d.id) z ORDER BY 1", &["1,7,8", "2,8,9", "3,9,"]),
            ("SELECT id, get_field(s, 'a') FROM (SELECT id, named_struct('a', v) AS s FROM (SELECT d.id, coalesce(q.id, 0) AS v FROM d LEFT JOIN q ON q.id = d.id) p) z ORDER BY 1", &["1,1", "2,2", "3,0"]),
            // (what is read for a join's ON, whose own columns' places are its sides'; DataFusion gives this one too)
            ("SELECT z.id, d.x FROM d JOIN (SELECT id, o FROM q) z ON d.x = get_field(z.o, 'b') ORDER BY 1", &["1,0", "2,0"]),
        ] {
            let frame = ours.sql(sql).await.unwrap();
            let plan = frame.clone().into_optimized_plan().unwrap();
            assert_eq!(of(frame.collect().await.unwrap()), want, "{sql}: {plan}");
            let theirs = async { theirs.sql(sql).await?.collect().await }.await.map(of).unwrap_or_default();
            assert_eq!(theirs == want, sql.contains("ON d.x ="), "DataFusion's own answer: {sql}");
            // (under the join only what is of a column was taken out, and that where one is asked for)
            let mut under = 0;
            any_step(&plan, &mut |p| {
                if let LogicalPlan::Join(j) = p {
                    any_step(&j.right, &mut |p| {
                        if let LogicalPlan::Projection(list) = p {
                            assert!(!list.expr.iter().any(stays), "{plan}");
                            under += list.expr.iter().filter(|e| taken(e).is_some()).count();
                        }
                        false
                    });
                }
                false
            });
            assert_eq!(under > 0, sql.contains("get_field(o, 'a')") || sql.contains("get_field(z.o, 'b')"), "{plan}");
        }
    }

    /// The items of a select list by which the rule would mix it up with the step below (`tests/forms/worked_out_fields.slt` has the
    /// answers).
    #[test]
    fn a_select_list_tells_which_value_a_name_has() {
        let t = |name: &str| table_scan(Some(name), &Schema::new(vec![Field::new("price", DataType::Float64, true), Field::new("n", DataType::Int64, true)]), None).unwrap();
        let of = |below: LogicalPlanBuilder, e: Expr| telling(&Projection::try_new(vec![e], Arc::new(below.build().unwrap())).unwrap())[0];
        for (e, is) in [
            ((col("t.price") * lit(2.0)).alias("price"), true),
            (col("t.n").alias("price"), true),
            (col("t.price"), false),
            ((col("t.price") * lit(2.0)).alias("twice"), false),
            (col("t.price").alias("__datafusion_extracted_1"), false),
        ] {
            assert_eq!(of(t("t"), e.clone()), is, "{e}");
        }
        let two = || t("t").cross_join(t("u").build().unwrap()).unwrap();
        assert!(of(two(), col("u.price")) && of(two(), col("t.n")) && !of(two(), col("u.price").alias("other")));
    }
}
