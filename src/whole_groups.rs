//! A GROUP BY groups by what it names. DataFusion's planner adds each column that a plain key tells (one of a table grouped by
//! its PRIMARY KEY) to the GROUP BY, so that a SELECT may name it, and beside ROLLUP, CUBE or GROUPING SETS it adds it to every
//! set: `GROUP BY id, ROLLUP (id, c)` never rolled `c` up, without a word (55.1, 12-22). Here the plain keys are written as
//! one set of their own, `GROUPING SETS ((id)), ROLLUP (id, c)`, which means the same and has nothing added to it. And the
//! planner reads a place, `GROUP BY 1`, only where it stands plain: inside a set each is written as the item it names; and it
//! refuses a key of several columns, `ROLLUP ((a, b), c)`, and a ROLLUP or CUBE among other sets, `GROUPING SETS (a, ROLLUP (b))`,
//! which are written as the sets they stand for. A key in brackets is its columns, `GROUP BY (a, b)`, and `()` none, as in Postgres.

use crate::text;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Aggregate, Expr as Planned, GroupingSet, LogicalPlan};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Select, SelectItem, Value, VisitorMut};
use std::ops::ControlFlow;

/// Whether `sql` may have such a GROUP BY.
pub fn wanted(sql: &str) -> bool { text::has_word_ci(sql, &["rollup", "cube", "grouping"]) || in_brackets(sql) }

/// May `sql` have a key in brackets, `(a, b)` or `()`: those that no name stands before, but BY (`now()` is a call)?
fn in_brackets(sql: &str) -> bool {
    sql.match_indices('(').any(|(at, _)| {
        let before = sql[..at].trim_end();
        before.ends_with(',') || before.get(before.len().saturating_sub(2)..).is_some_and(|w| w.eq_ignore_ascii_case("by"))
    }) && text::has_word_ci(sql, &["group"])
}

fn sets(e: &Expr) -> bool { matches!(e, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)) }

/// Each place (`GROUP BY ROLLUP (1, 2)`) of `stmt`'s GROUP BYs with sets written as the item it names, refused where it names
/// none, and each key of several columns as sets (`listed`).
pub fn by_items(stmt: &mut Statement) -> Result<()> {
    let mut at = stmt;
    while let Statement::Explain(e) = at {
        at = &mut e.statement;
    }
    let Statement::Statement(s) = at else { return Ok(()) };
    match crate::walk::visit_mut(s.as_mut(), &mut Places) {
        ControlFlow::Break(refused) => Err(crate::codes::for_datafusion(refused)),
        ControlFlow::Continue(()) => Ok(()),
    }
}

struct Places;

impl VisitorMut for Places {
    type Break = anyhow::Error;

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        let GroupByExpr::Expressions(by, _) = &mut s.group_by else { return ControlFlow::Continue(()) };
        let keys = by.len();
        if by.iter().any(|e| matches!(e, Expr::Tuple(_))) {
            *by = std::mem::take(by).into_iter().flat_map(|e| match e {
                Expr::Tuple(of) => of,
                e => vec![e],
            }).collect();
        }
        if by.is_empty() && keys > 0 {
            by.push(Expr::GroupingSets(vec![vec![]])); // (one group, of no rows too)
        }
        if !by.iter().any(sets) {
            return ControlFlow::Continue(());
        }
        by.iter_mut().for_each(flat);
        let items = &s.projection;
        let mut named: Vec<(usize, Expr)> = vec![]; // (each place read in a set, and its item)
        for e in by.iter_mut() {
            let (keys, in_sets): (Vec<&mut Expr>, bool) = match e {
                Expr::Rollup(s) | Expr::Cube(s) | Expr::GroupingSets(s) => (s.iter_mut().flatten().collect(), true),
                e => (vec![e], false),
            };
            for key in keys {
                let Some(place) = place(key) else { continue };
                // (behind a `*` no place can be told before the plan)
                if items.iter().take(place.max(1)).any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))) {
                    continue;
                }
                let Some(SelectItem::UnnamedExpr(item) | SelectItem::ExprWithAlias { expr: item, .. }) = place.checked_sub(1).and_then(|i| items.get(i)) else {
                    return ControlFlow::Break(crate::codes::coded("42P10", format!("GROUP BY position {place} is not in select list")));
                };
                // (told apart by nothing but their place, which the plan doesn't keep: each would be NULL where the other is)
                if in_sets && named.iter().any(|(p, e)| *p != place && e == item) {
                    return ControlFlow::Break(crate::codes::coded("0A000", format!("ROLLUP, CUBE or GROUPING SETS of {item} twice: group by it once, and SELECT it once")));
                }
                named.push((place, item.clone()));
                *key = match item {
                    Expr::Value(_) => Expr::Nested(Box::new(item.clone())), // (a value, no place)
                    _ => item.clone(),
                };
            }
        }
        by.iter_mut().for_each(listed);
        ControlFlow::Continue(())
    }
}

/// Did the planner refuse a statement (`said`) for a key that a GROUP BY names twice? It counts the keys as written and the columns
/// they make, and holds what the first tell against the second wherever another step reads the query: a FROM's subquery, a DISTINCT.
pub fn names_twice(said: &str) -> bool { said.contains("Invalid functional dependency") }

/// Each key that a GROUP BY of `stmt` names again left out: `GROUP BY a, t.a`, `SELECT a, a AS b … GROUP BY 1, 2`. Whether any was.
/// (A name that an item gives may be a column's too, which only the plan tells: it is another key here.)
pub fn once(stmt: &mut Statement) -> bool {
    struct Once(bool);
    impl VisitorMut for Once {
        type Break = ();
        fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
            let GroupByExpr::Expressions(by, _) = &mut s.group_by else { return ControlFlow::Continue(()) };
            if by.len() < 2 || by.iter().any(sets) {
                return ControlFlow::Continue(());
            }
            let table = match s.from.as_slice() {
                [one] if one.joins.is_empty() => crate::whole_rows::item_name(&one.relation),
                _ => None,
            };
            let meant = |key: &Expr| -> String {
                let item = place(key).and_then(|at| s.projection.get(..at)).filter(|items| !items.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))));
                let mut e = match item.and_then(|items| items.last()) {
                    Some(SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) => e,
                    _ => key,
                };
                while let Expr::Nested(of) = e {
                    e = of;
                }
                match e {
                    Expr::Identifier(name) => text::quoted(&text::ident(name)),
                    Expr::CompoundIdentifier(names) => {
                        let names: Vec<String> = names.iter().map(text::ident).collect();
                        match names.as_slice() {
                            [t, name] if table.as_ref() == Some(t) => text::quoted(name),
                            _ => names.iter().map(|n| text::quoted(n)).collect::<Vec<_>>().join("."),
                        }
                    }
                    e => text::print(e),
                }
            };
            let keys: Vec<String> = by.iter().map(meant).collect();
            let mut at = 0..;
            by.retain(|_| {
                let i = at.next().unwrap_or_default();
                !keys[..i].contains(&keys[i])
            });
            self.0 |= by.len() < keys.len();
            ControlFlow::Continue(())
        }
    }
    let mut once = Once(false);
    if let Some(stmt) = crate::untyped::tree(stmt) {
        let _ = crate::walk::visit_mut(stmt, &mut once);
    }
    once.0
}

/// A ROLLUP or CUBE with a key of several columns, `ROLLUP ((a, b), c)`, which the planner refuses, as the sets it stands for.
/// (One of twelve keys at most, Postgres's own limit for a CUBE; a longer one stays, and is refused.)
fn listed(by: &mut Expr) {
    let (Expr::Rollup(keys) | Expr::Cube(keys)) = &*by else { return };
    if keys.len() > 12 || keys.iter().all(|k| k.len() == 1) {
        return;
    }
    *by = Expr::GroupingSets(stands_for(matches!(by, Expr::Cube(_)), keys));
}

/// The sets a CUBE, or else a ROLLUP, of `keys` stands for, the fullest first.
fn stands_for(cube: bool, keys: &[Vec<Expr>]) -> Vec<Vec<Expr>> {
    let of = |keep: &dyn Fn(usize) -> bool| keys.iter().enumerate().filter(|(i, _)| keep(*i)).flat_map(|(_, k)| k.iter().cloned()).collect::<Vec<_>>();
    match cube {
        false => (0..=keys.len()).rev().map(|n| of(&|i| i < n)).collect(),
        true => (0..1_u32 << keys.len()).rev().map(|set| of(&|i| set >> i & 1 == 1)).collect(),
    }
}

/// GROUPING SETS with a ROLLUP or CUBE among them, which sqlparser reads as calls, with the sets it stands for in its place.
fn flat(by: &mut Expr) {
    let Expr::GroupingSets(all) = by else { return };
    let keys = |set: &[Expr]| -> Option<(bool, Vec<Vec<Expr>>)> {
        let [Expr::Function(f)] = set else { return None };
        let cube = match f.name.to_string().to_ascii_lowercase().as_str() {
            "cube" => true,
            "rollup" => false,
            _ => return None,
        };
        let FunctionArguments::List(l) = &f.args else { return None };
        let keys = l.args.iter().map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Tuple(key))) => Some(key.clone()),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(key)) => Some(vec![key.clone()]),
            _ => None,
        }).collect::<Option<Vec<_>>>()?;
        (keys.len() <= 12).then_some((cube, keys))
    };
    if all.iter().any(|set| keys(set).is_some()) {
        *all = std::mem::take(all).into_iter().flat_map(|set| match keys(&set) {
            Some((cube, keys)) => stands_for(cube, &keys),
            None => vec![set],
        }).collect();
    }
}

/// The place a key is: `1`, `(1)`.
fn place(key: &Expr) -> Option<usize> {
    match key {
        Expr::Nested(e) => place(e),
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// `stmt`, which `sql` was read as, planned: its GROUP BYs written so where it has such. Every planning of a statement goes through
/// here, the ones after a refusal too (`engine::planned_in`): each planned another way added a key's column to every set again.
pub fn planned<'a>(state: &'a SessionState, sql: &str, stmt: Statement) -> futures::future::BoxFuture<'a, Result<LogicalPlan>> {
    let whole = wanted(sql).then(|| whole(&stmt)).flatten();
    Box::pin(async move {
        match whole {
            Some(w) => w.planned(state, stmt).await,
            None => state.statement_to_plan(stmt).await,
        }
    })
}

/// What a refusal of `Whole::planned`'s says to write.
const NAME_THEM: &str = "name every column of the SELECT in the GROUP BY";

/// Whether `e` is one of those: it says what to write, where the refusal before it may not.
pub fn refused(e: &DataFusionError) -> bool { e.to_string().contains(NAME_THEM) }

/// A statement whose GROUP BYs are written so, and the columns that their sets name.
struct Whole {
    stmt: Statement,
    in_sets: Vec<String>,
}

/// `stmt` written so, where it has such a GROUP BY.
fn whole(stmt: &Statement) -> Option<Whole> {
    let mut stmt = stmt.clone();
    let mut in_sets = InSets::default();
    let mut at = &mut stmt;
    while let Statement::Explain(e) = at {
        at = &mut e.statement;
    }
    if let Statement::Statement(s) = at {
        let _ = crate::walk::visit_mut(s.as_mut(), &mut in_sets);
    }
    (!in_sets.0.is_empty()).then_some(Whole { stmt, in_sets: in_sets.0 })
}

#[derive(Default)]
struct InSets(Vec<String>);

impl VisitorMut for InSets {
    type Break = ();

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
        let GroupByExpr::Expressions(by, _) = &mut s.group_by else { return ControlFlow::Continue(()) };
        // (a place behind a `*`, `GROUP BY 1, ROLLUP (c)`, is read only where it stands plain)
        if !by.iter().any(sets) || by.iter().all(sets) || by.iter().any(|e| matches!(e, Expr::Value(_))) {
            return ControlFlow::Continue(());
        }
        let (sets, plain): (Vec<_>, Vec<_>) = std::mem::take(by).into_iter().partition(sets);
        for e in &sets {
            let (Expr::Rollup(s) | Expr::Cube(s) | Expr::GroupingSets(s)) = e else { continue };
            self.0.extend(s.iter().flatten().filter_map(|e| match e {
                Expr::Identifier(c) => Some(text::ident(c)),
                Expr::CompoundIdentifier(c) => c.last().map(text::ident),
                _ => None,
            }));
        }
        *by = std::iter::once(Expr::GroupingSets(vec![plain])).chain(sets).collect();
        ControlFlow::Continue(())
    }
}

impl Whole {
    /// Its plan. One that names a column beside its GROUP BY, which a key may tell, is planned `as_written`, and refused
    /// where a column of the sets was then added to each of them.
    async fn planned(self, state: &SessionState, as_written: Statement) -> Result<LogicalPlan> {
        match state.statement_to_plan(self.stmt).await {
            Err(e) if e.to_string().contains("must appear in the GROUP BY clause") => {}
            plan => return plan,
        }
        let plan = state.statement_to_plan(as_written).await?;
        let mut added = None;
        crate::optimize::steps_seen(&plan, &mut |p| {
            if let LogicalPlan::Aggregate(a) = p {
                added = added_to_each(a, &self.in_sets);
            }
            Ok(if added.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        match added {
            None => Ok(plan),
            Some(c) => Err(crate::codes::for_datafusion(crate::codes::coded(
                "0A000",
                format!("a GROUP BY of a key beside ROLLUP, CUBE or GROUPING SETS of a column it tells (\"{c}\"), and a column in neither: {NAME_THEM}"),
            ))),
        }
    }
}

/// A column of `in_sets` that stands in each set of `a` and that a key there tells.
fn added_to_each(a: &Aggregate, in_sets: &[String]) -> Option<String> {
    let [Planned::GroupingSet(GroupingSet::GroupingSets(sets))] = &a.group_expr[..] else { return None };
    let schema = a.input.schema();
    let column = |i: &usize| Column::from(schema.qualified_field(*i));
    let in_each = |c: &Column| sets.iter().all(|s| s.iter().any(|e| matches!(e, Planned::Column(of) if of == c)));
    schema.functional_dependencies().iter().filter(|d| d.source_indices.iter().all(|i| in_each(&column(i)))).find_map(|d| {
        d.target_indices.iter().filter(|i| !d.source_indices.contains(i)).map(column).find(|c| in_sets.contains(&c.name) && in_each(c)).map(|c| c.name)
    })
}

#[cfg(test)]
mod tests {
    use datafusion::sql::parser::DFParser;

    #[test]
    fn a_place_in_a_set_is_the_item_it_names() {
        for (sql, want) in [
            ("SELECT a + 1 AS n, b, count(*) FROM t GROUP BY ROLLUP (1, 2)", Ok("GROUP BY ROLLUP (a + 1, b)")),
            ("SELECT a, b, c, count(*) FROM t GROUP BY ROLLUP ((1, 2), c)", Ok("GROUP BY GROUPING SETS ((a, b, c), (a, b), ())")),
            ("SELECT a, b, c, count(*) FROM t GROUP BY CUBE ((a, b), 3)", Ok("GROUP BY GROUPING SETS ((a, b, c), (c), (a, b), ())")),
            ("SELECT a, b, count(*) FROM t GROUP BY GROUPING SETS ((1), (2), ())", Ok("GROUP BY GROUPING SETS ((a), (b), ())")),
            ("SELECT a, b, c, count(*) FROM t GROUP BY 1, ROLLUP (2, c)", Ok("GROUP BY a, ROLLUP (b, c)")),
            ("SELECT 7, count(*) FROM t GROUP BY ROLLUP (1)", Ok("GROUP BY ROLLUP (((7)))")),
            ("SELECT *, count(*) FROM t GROUP BY 1, ROLLUP (2)", Ok("GROUP BY 1, ROLLUP (2)")),
            ("SELECT a, count(*) FROM t GROUP BY 1", Ok("GROUP BY 1")),
            ("SELECT a FROM t GROUP BY ROLLUP (2)", Err("GROUP BY position 2 is not in select list")),
            ("SELECT a FROM t GROUP BY 0, ROLLUP (1)", Err("GROUP BY position 0 is not in select list")),
            ("SELECT a, a AS b FROM t GROUP BY ROLLUP (1, 2)", Err("ROLLUP, CUBE or GROUPING SETS of a twice")),
            // (a key in brackets is its columns, and may have none; sets among sets)
            ("SELECT a, b, count(*) FROM t GROUP BY (a, b)", Ok("GROUP BY a, b")),
            ("SELECT a, b, count(*) FROM t GROUP BY (1, b), (), ROLLUP (c)", Ok("GROUP BY a, b, ROLLUP (c)")),
            ("SELECT a, count(*) FROM t GROUP BY a, ()", Ok("GROUP BY a")),
            ("SELECT count(*) FROM t GROUP BY ( ), ()", Ok("GROUP BY GROUPING SETS (())")),
            ("SELECT a, b, count(*) FROM t GROUP BY GROUPING SETS (a, ROLLUP (1, b), CUBE ((a, 2)))", Ok("GROUP BY GROUPING SETS ((a), (a, b), (a), (), (a, b), ())")),
        ] {
            assert!(super::wanted(sql) || !sql.contains("BY ("), "{sql}");
            let mut stmt = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
            let made = super::by_items(&mut stmt).map(|()| stmt.to_string());
            match want {
                Ok(by) => assert_eq!(made.unwrap().split_once(" GROUP").map(|(_, by)| format!("GROUP{by}")).as_deref(), Some(by), "{sql}"),
                Err(why) => assert!(made.unwrap_err().to_string().contains(why), "{sql}"),
            }
        }
    }

    #[test]
    fn a_key_named_twice_is_named_once() {
        for (sql, want) in [
            ("SELECT a FROM t GROUP BY a, a", Some("BY a")),
            ("SELECT a, a AS b, c FROM t GROUP BY 1, 2, 3", Some("BY 1, 3")),
            ("SELECT a, b FROM t GROUP BY b, (a), 1, \"a\"", Some("BY b, (a)")),
            ("SELECT 1 FROM t AS q GROUP BY q.a, a, upper(b), upper(b)", Some("BY q.a, upper(b)")),
            ("SELECT DISTINCT * FROM (SELECT a FROM t GROUP BY a, 1) AS q", Some("BY a) AS q")),
            // (columns of two tables, a field of a column `s`, a name that an item gives and one behind a `*`: each may be another's)
            ("SELECT 1 FROM t, u GROUP BY t.a, a", None),
            ("SELECT 1 FROM t GROUP BY s.a, a", None),
            ("SELECT a AS x, a AS y FROM t GROUP BY x, y", None),
            ("SELECT *, a FROM t GROUP BY a, 2", None),
            ("SELECT a, b FROM t GROUP BY a, ROLLUP (a, a)", None),
        ] {
            let mut stmt = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
            let by = super::once(&mut stmt).then(|| stmt.to_string()).map(|s| s[s.find("BY").unwrap()..].to_string());
            assert_eq!(by.as_deref(), want, "{sql}");
        }
    }

    #[test]
    fn plain_keys_beside_sets_are_a_set_of_their_own() {
        for (sql, want) in [
            ("SELECT id, c FROM t GROUP BY id, ROLLUP (id, c)", Some("SELECT id, c FROM t GROUP BY GROUPING SETS ((id)), ROLLUP (id, c)")),
            ("SELECT 1 FROM t GROUP BY CUBE (a), b, d + 1", Some("SELECT 1 FROM t GROUP BY GROUPING SETS ((b, d + 1)), CUBE (a)")),
            ("SELECT * FROM (SELECT a FROM t GROUP BY a, GROUPING SETS ((b), ())) q", Some("SELECT * FROM (SELECT a FROM t GROUP BY GROUPING SETS ((a)), GROUPING SETS ((b), ())) q")),
            ("SELECT id, c FROM t GROUP BY ROLLUP (id, c)", None),
            ("SELECT id, c FROM t GROUP BY 1, ROLLUP (c)", None),
            ("SELECT id, c FROM t GROUP BY id, c", None),
        ] {
            let made = super::whole(&DFParser::parse_sql(sql).unwrap().pop_front().unwrap());
            assert_eq!(made.map(|w| w.stmt.to_string().replace(" AS q", " q")).as_deref(), want, "{sql}");
        }
    }
}
