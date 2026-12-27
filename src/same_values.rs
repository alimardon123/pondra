//! Whether a plan whose select lists were moved, merged or dropped still gives the values it gave. Each column of the two
//! is worked back to what the steps with rows of their own give, through every select list and name between, and so are
//! those steps' own expressions; a union's column is its value in each side, so a value worked out in the sides is the one
//! that was worked out over them. `apart::Leaves` asks this of all that DataFusion's `push_down_leaf_projections` makes: the
//! rule tells select lists apart by their columns' names alone, and dropped one that gave a name another value (12-26).
//!
//! It may say no to two plans that are the same (a rule that writes an expression another way): the caller keeps the plan it
//! had then. A value that goes below an outer join is taken for the same one, as a field of a row that isn't there is NULL either
//! way (`apart::stays` holds back the values that aren't).
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{internal_err, Column, DFSchema, JoinType, Result};
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
use std::collections::HashMap;

/// Whether `after` gives the columns of `before`, value for value and in their order, its steps but for select lists and names
/// being `before`'s.
pub(crate) fn same_values(before: &LogicalPlan, after: &LogicalPlan) -> bool {
    let mut numbers = Numbers::default();
    let (mut steps, mut now) = (vec![], vec![]);
    let was = numbers.columns(before, &mut steps);
    matches!((was, numbers.columns(after, &mut now)), (Ok(was), Ok(is)) if was == is) && steps == now
}

/// The values met so far, each a number: one number is one value.
#[derive(Default)]
struct Numbers {
    known: HashMap<String, usize>,
    /// A union's column: the union (a step's number) and its value in each side.
    sides: HashMap<usize, (usize, Vec<usize>)>,
}

/// What a step's expressions read: an input's columns and their values.
type Reads<'a> = [(&'a DFSchema, &'a [usize])];

impl Numbers {
    fn number(&mut self, of: String) -> usize {
        let next = self.known.len();
        *self.known.entry(of).or_insert(next)
    }

    /// The values of `plan`'s columns. `steps`: what each step with rows of its own says, in the order they are met.
    fn columns(&mut self, plan: &LogicalPlan, steps: &mut Vec<String>) -> Result<Vec<usize>> {
        match plan {
            LogicalPlan::SubqueryAlias(a) => {
                let below = self.columns(&a.input, steps)?;
                // (a name kept over an input that has other columns by now would read them by the wrong places)
                return if below.len() == a.schema.fields().len() { Ok(below) } else { internal_err!("a name over other columns than its own") };
            }
            LogicalPlan::Projection(p) => {
                let below = self.columns(&p.input, steps)?;
                return p.expr.iter().map(|e| self.value(e, &[(p.input.schema(), &below)])).collect();
            }
            _ => {}
        }
        let at = steps.len();
        steps.push(String::new());
        let inputs = plan.inputs();
        let below = inputs.iter().map(|i| self.columns(i, steps)).collect::<Result<Vec<_>>>()?;
        let reads: Vec<(&DFSchema, &[usize])> = inputs.iter().zip(&below).map(|(i, c)| (i.schema().as_ref(), c.as_slice())).collect();
        let mut says = match plan {
            // (each side of a key read from its own input)
            LogicalPlan::Join(j) => {
                let mut keys = vec![];
                for (l, r) in &j.on {
                    keys.extend([self.value(l, &reads[..1])?, self.value(r, &reads[1..])?]);
                }
                keys.into_iter().map(Ok).chain(j.filter.iter().map(|e| self.value(e, &reads))).collect::<Result<Vec<_>>>()?
            }
            _ if inputs.is_empty() => vec![],
            _ => plan.expressions().iter().map(|e| self.value(e, &reads)).collect::<Result<Vec<_>>>()?,
        };
        let width = plan.schema().fields().len();
        let own = |numbers: &mut Self, n: usize| (0..n).map(|i| numbers.number(format!("{at}.{i}"))).collect::<Vec<_>>();
        let gives = match plan {
            LogicalPlan::Filter(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Repartition(_) => below[0].clone(),
            LogicalPlan::Distinct(Distinct::All(_)) => {
                says.extend(&below[0]); // (its rows are told apart by every column)
                below[0].clone()
            }
            LogicalPlan::Window(w) => [below[0].clone(), own(self, w.window_expr.len())].concat(),
            LogicalPlan::Join(j) => match j.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => below.concat(),
                JoinType::LeftSemi | JoinType::LeftAnti => below[0].clone(),
                JoinType::RightSemi | JoinType::RightAnti => below[1].clone(),
                JoinType::LeftMark => [below[0].clone(), own(self, 1)].concat(),
                JoinType::RightMark => [below[1].clone(), own(self, 1)].concat(),
            },
            LogicalPlan::Union(_) => (0..width).map(|i| {
                let each = below.iter().map(|side| side.get(i).copied()).collect::<Option<Vec<_>>>();
                each.map_or_else(|| internal_err!("a union's side is short of a column"), |each| Ok(self.of_union(at, each)))
            }).collect::<Result<_>>()?,
            // (its columns are its own, and it may read every column below)
            _ => {
                says.extend(below.iter().flatten());
                own(self, width)
            }
        };
        if gives.len() != width {
            return internal_err!("a step gives {width} columns, not {}", gives.len());
        }
        // (of a step with nothing below, its columns' names say what it reads, and its filters are its own)
        let leaf = inputs.is_empty().then(|| (plan.schema().field_names(), plan.expressions().iter().map(|e| e.to_string()).collect::<Vec<_>>()));
        steps[at] = format!("{:?} {says:?} {leaf:?}", std::mem::discriminant(plan));
        Ok(gives)
    }

    fn of_union(&mut self, union: usize, each: Vec<usize>) -> usize {
        let n = self.number(format!("{union}|{each:?}"));
        self.sides.insert(n, (union, each));
        n
    }

    /// The value of `e` over what a step reads.
    fn value(&mut self, e: &Expr, reads: &Reads) -> Result<usize> {
        // (each part becomes its number, from the leaves up)
        let done = crate::optimize::expr_up(e.clone(), &mut |x| {
            let n = match &x {
                Expr::Column(c) => {
                    let found = reads.iter().find_map(|(schema, values)| Some(values[schema.index_of_column_by_name(c.relation.as_ref(), &c.name)?]));
                    match found {
                        Some(n) => n,
                        None => return internal_err!("no column {c}"),
                    }
                }
                Expr::Alias(a) => return Ok(Transformed::yes(a.expr.as_ref().clone())),
                _ => self.part(&x)?,
            };
            Ok(Transformed::yes(Expr::Column(Column::new_unqualified(format!("{NUMBER}{n}")))))
        })?;
        read(&done.data).map_or_else(|| internal_err!("a value with no number"), Ok)
    }

    /// The number of an expression whose parts are numbers. One that reads a union's columns, and no other union's, is worked out in
    /// each side, wherever the plan has it.
    fn part(&mut self, e: &Expr) -> Result<usize> {
        let reads: Vec<usize> = e.column_refs().into_iter().filter_map(|c| c.name.strip_prefix(NUMBER)?.parse().ok()).collect();
        let mut unions = reads.iter().filter_map(|n| self.sides.get(n)).map(|(union, each)| (*union, each.len()));
        let Some((union, sides)) = unions.next() else { return Ok(self.number(e.to_string())) };
        if unions.any(|other| other != (union, sides)) {
            return Ok(self.number(e.to_string()));
        }
        let mut each = vec![];
        for side in 0..sides {
            let there = crate::optimize::expr_up(e.clone(), &mut |x| {
                Ok(match read(&x).and_then(|n| self.sides.get(&n)) {
                    Some((_, each)) => Transformed::yes(Expr::Column(Column::new_unqualified(format!("{NUMBER}{}", each[side])))),
                    None => Transformed::no(x),
                })
            })?;
            each.push(self.part(&there.data)?);
        }
        Ok(self.of_union(union, each))
    }
}

/// What a value's number is written with, as a column of an expression.
const NUMBER: &str = "#";

/// The number `e` is.
fn read(e: &Expr) -> Option<usize> {
    let Expr::Column(c) = e else { return None };
    c.name.strip_prefix(NUMBER)?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::{col, lit, table_scan, LogicalPlanBuilder};

    fn table(name: &str) -> LogicalPlanBuilder {
        let fields = ["a", "b"].map(|n| Field::new(n, DataType::Int64, true));
        table_scan(Some(name), &Schema::new(fields.to_vec()), None).unwrap()
    }

    /// `p`'s select lists moved, merged and split say the same; one dropped, or read in another's place, doesn't.
    #[test]
    fn a_dropped_list_is_seen() {
        let plus = || (col("t.a") + lit(1)).alias("a");
        let built = |p: LogicalPlanBuilder| p.build().unwrap();
        let over = |p: LogicalPlanBuilder| built(p.filter(col("a").gt(lit(3))).unwrap().project([col("a"), col("b")]).unwrap());
        let before = over(table("t").project([plus(), col("t.b")]).unwrap());
        let split = table("t").project([col("t.b"), (col("t.a") + lit(1)).alias("x")]).unwrap().project([col("x").alias("a"), col("b")]).unwrap();
        assert!(same_values(&before, &over(split)), "split in two");
        assert!(same_values(&before, &over(table("t").alias("q").unwrap().project([(col("q.a") + lit(1)).alias("a"), col("q.b")]).unwrap())), "under a name");
        assert!(!same_values(&before, &over(table("t"))), "dropped");
        assert!(!same_values(&before, &built(table("t").filter(col("a").gt(lit(3))).unwrap().project([plus(), col("t.b")]).unwrap())), "dropped under the filter alone");
        assert!(!same_values(&before, &over(table("u").project([(col("u.a") + lit(1)).alias("b"), col("u.b").alias("a")]).unwrap())), "in the other's place");
        // (one of two columns of a name, taken by its table)
        let both = || table("t").join_on(table("u").build().unwrap(), JoinType::Left, [col("t.b").eq(col("u.b"))]).unwrap();
        let q = |p: LogicalPlanBuilder, of: &str| built(p.project([col(format!("{of}.a")), col("t.b")]).unwrap().alias("q").unwrap());
        assert!(same_values(&q(both(), "u"), &q(both(), "u")) && !same_values(&q(both(), "u"), &q(both(), "t")));
    }

    /// A value worked out in each side of a union is the one worked out over it; one that a side has otherwise isn't.
    #[test]
    fn a_unions_sides_are_told_apart() {
        let sum = || (col("a") * col("b") + lit(2i64)).alias("c");
        let of = |t: &str, by: i64| table(t).project([(col("a") * col("b") + lit(by)).alias("c"), col("b")]).unwrap();
        let union = |l: LogicalPlanBuilder, r: LogicalPlanBuilder| l.union(r.build().unwrap()).unwrap();
        let over = union(table("t"), table("u")).project([sum(), col("b")]).unwrap().build().unwrap();
        assert!(same_values(&over, &union(of("t", 2), of("u", 2)).build().unwrap()));
        assert!(!same_values(&over, &union(of("t", 2), of("u", 3)).build().unwrap()));
        let thrice = |p: LogicalPlanBuilder| p.project([col("c") + col("c") * lit(3)]).unwrap().build().unwrap();
        let nested = union(union(table("t"), table("u")).project([sum(), col("b")]).unwrap(), of("t", 2));
        let flat = union(union(of("t", 2), of("u", 2)), of("t", 2));
        assert!(same_values(&thrice(nested), &thrice(flat)));
    }
}
