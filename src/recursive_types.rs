//! The types of a recursive query's columns. DataFusion gives each the type its first term has as the SQL planner reads it, and casts
//! what a step gives to that, without a word: `SELECT 1000.00 AS bal UNION ALL SELECT bal * 1.01 …` rounded each month's balance to
//! two places, where a NUMERIC of Postgres's has every digit, and `SELECT 1 AS x UNION ALL SELECT x * 1.5` gave whole numbers. And a
//! column that the analyzer gives another type than the planner did (`v / 2.0`, a CASE of whole numbers and decimals) was refused
//! as the query began to run, its working table of the one and its rows of the other.
//!
//! So a recursive query of either kind (`needed`) is planned once more, each term cast to a type that holds what both give (`typed`):
//! a DECIMAL has the places a step gives, up to `PLACES` where each step gives more; a whole number or a DECIMAL that a DOUBLE is
//! added to is a DOUBLE, a DATE with an hour a TIMESTAMP, and an untyped NULL whatever a step gives. Whole numbers stay of the
//! first term's type, where one past it is refused, and so do texts.

use crate::asks::Asks;
use crate::text::{print, quoted};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, Query, SetExpr, SetOperator, TableFactor, VisitorMut};
use std::ops::ControlFlow;

/// The places a column's DECIMAL has where each step gives more than the one before (`x * 1.01`): as many as a division gives.
const PLACES: i8 = 16;

/// What a term that `typed` cast is called inside its casts.
const TERM: &str = "__pondra_term";

/// Whether `sql` may have a recursive query, and none that `typed` wrote.
pub(crate) fn wanted(sql: &str) -> bool { crate::text::has_word_ci(sql, &["recursive"]) && !sql.contains(TERM) }

/// Whether `plan` has a recursive query with a column that its steps lose something of, or whose type the analyzer doesn't leave as
/// it is in either term.
pub(crate) fn needed(state: &SessionState, plan: &LogicalPlan) -> bool {
    let other = |term: &LogicalPlan, held: &DFSchema| analyzed(state, term.clone()).is_ok_and(|types| types.iter().ne(held.fields().iter().map(|f| f.data_type())));
    crate::optimize::any_step(plan, &mut |p| match p {
        LogicalPlan::RecursiveQuery(r) => cut(&r.recursive_term) || other(&r.static_term, r.static_term.schema()) || other(&r.recursive_term, r.static_term.schema()),
        _ => false,
    })
}

/// Whether an item of `step`, a recursive term cast to its query's types, is cast to a type that doesn't hold it.
fn cut(step: &LogicalPlan) -> bool {
    let LogicalPlan::Projection(p) = step else { return false };
    p.expr.iter().any(|e| match e.clone().unalias() {
        Expr::Cast(c) => c.expr.get_type(p.input.schema()).is_ok_and(|from| loses(&from, c.field.data_type())),
        _ => false,
    })
}

/// Whether a value of type `from` may lose a part of it in `to`, or be refused there as past a DECIMAL's digits.
fn loses(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (from, DataType::Null) => !from.is_null(),
        (from, to) if to.is_integer() => from.is_decimal() || from.is_floating(),
        (from, to) if to.is_decimal() => from.is_floating() || digits(from).zip(digits(to)).is_some_and(|(from, to)| from.0 > to.0 || from.1 > to.1),
        (DataType::Timestamp(..), to) => matches!(to, DataType::Date32 | DataType::Date64),
        _ => false,
    }
}

/// How many digits a DECIMAL's or a whole number's type has before its point and after it; none for another type.
fn digits(t: &DataType) -> Option<(i16, i8)> {
    Some(match t {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => (*p as i16 - *s as i16, *s),
        DataType::Int8 | DataType::UInt8 => (3, 0),
        DataType::Int16 | DataType::UInt16 => (5, 0),
        DataType::Int32 | DataType::UInt32 => (10, 0),
        DataType::Int64 => (19, 0),
        DataType::UInt64 => (20, 0),
        _ => return None,
    })
}

/// The type of a column that is of type `held` so far, where a step gives it values of type `step`. `again`: its places grew before.
fn room(held: &DataType, step: &DataType, again: bool) -> DataType {
    match (digits(held), digits(step)) {
        _ if !loses(step, held) => held.clone(),
        (Some((_, had)), Some((_, places))) => DataType::Decimal128(38, if places <= had { had } else { had.max(if again { PLACES } else { places.min(PLACES) }) }),
        (Some(_), None) if step.is_floating() => DataType::Float64,
        _ => step.clone(),
    }
}

/// `stmt` with the terms of its recursive queries cast to the types they need (the module's doc), in the order they are written: one
/// may read those before it. None where that changes nothing.
pub(crate) async fn typed(state: &SessionState, mut stmt: Statement) -> anyhow::Result<Option<Statement>> {
    let Some(tree) = crate::untyped::tree(&mut stmt) else { return Ok(None) };
    let mut changed = false;
    for at in 0.. {
        let Some(own) = Terms::of(tree, at) else { break };
        let first = types(state, &own.first).await?;
        let mut held = first.analyzed.clone();
        for round in 0..5 {
            let now = own.cast(&held, &first, None)?;
            now.put(tree, at);
            let step = types(state, &Terms::of(tree, at).expect("a recursive query is still there").step).await?;
            anyhow::ensure!(step.analyzed.len() == held.len(), "the terms differ in their columns"); // (the planner's to refuse)
            let next: Vec<_> = held.iter().zip(&step.analyzed).map(|(held, step)| room(held, step, round > 0)).collect();
            if next == held {
                // (a step's own column is cast by the planner where it reads it as of another type, and here where only the analyzer does)
                let now = own.cast(&held, &first, Some(&step))?;
                changed |= now.left != own.left || now.right != own.right;
                now.put(tree, at);
                break;
            }
            held = next;
        }
    }
    Ok(changed.then_some(stmt))
}

/// The columns of a query: their names, their types as the SQL planner has them, and as the analyzer leaves them.
struct Types {
    names: Vec<String>,
    planned: Vec<DataType>,
    analyzed: Vec<DataType>,
}

async fn types(state: &SessionState, sql: &str) -> anyhow::Result<Types> {
    let plan = crate::engine::probed(state, sql).await?;
    let fields = plan.schema().fields().clone();
    Ok(Types { names: fields.iter().map(|f| f.name().clone()).collect(), planned: fields.iter().map(|f| f.data_type().clone()).collect(), analyzed: analyzed(state, plan)? })
}

fn analyzed(state: &SessionState, plan: LogicalPlan) -> datafusion::common::Result<Vec<DataType>> {
    let plan = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})?;
    Ok(plan.schema().fields().iter().map(|f| f.data_type().clone()).collect())
}

/// The two terms of a recursive query, and each as a query of its own, under the WITH queries it may read: in the second the
/// recursive one is its first term.
struct Terms {
    left: SetExpr,
    right: SetExpr,
    first: String,
    step: String,
    /// How many of its columns the WITH's list names.
    named: usize,
}

impl Terms {
    /// Those of the recursive query `at` places on in `tree`.
    fn of(tree: &mut ast::Statement, at: usize) -> Option<Terms> {
        let mut found = None;
        Each { asks: Asks::default(), at, f: &mut |asks, named, left, right| {
            found = Some(Terms { first: asks.over(print(&*left)), step: asks.over(print(&*right)), left: left.clone(), right: right.clone(), named });
        } }.walk(tree);
        found
    }

    /// Puts them in place of those `at` places on in `tree`.
    fn put(self, tree: &mut ast::Statement, at: usize) {
        let mut terms = Some((self.left, self.right));
        Each { asks: Asks::default(), at, f: &mut |_, _, left, right| {
            if let Some(ours) = terms.take() {
                (*left, *right) = ours;
            }
        } }.walk(tree);
    }

    /// The terms with their columns cast to `held`: the first's where the planner has it of another type, and the step's where only
    /// the analyzer has.
    fn cast(&self, held: &[DataType], first: &Types, step: Option<&Types>) -> anyhow::Result<Terms> {
        let left = held.iter().zip(&first.planned).map(|(held, planned)| (held != planned).then_some(held)).collect::<Vec<_>>();
        let right = step.map_or_else(Vec::new, |s| held.iter().zip(&s.planned).zip(&s.analyzed).map(|((held, planned), analyzed)| (held == planned && held != analyzed).then_some(held)).collect());
        Ok(Terms { left: cast(&self.left, &left, &first.names, self.named)?, right: cast(&self.right, &right, &first.names, held.len())?, first: String::new(), step: String::new(), named: self.named })
    }
}

/// `term` with its columns cast to the types `to` gives, and named as they were past the first `named`.
fn cast(term: &SetExpr, to: &[Option<&DataType>], names: &[String], named: usize) -> anyhow::Result<SetExpr> {
    if to.iter().all(Option::is_none) {
        return Ok(term.clone());
    }
    let columns: Vec<String> = (0..to.len()).map(|i| format!("c{i}")).collect();
    let items = to.iter().zip(&columns).zip(names).enumerate().map(|(i, ((to, c), name))| {
        let value = to.map_or_else(|| c.clone(), |to| format!("arrow_cast({c}, {})", crate::text::plain_lit(&to.to_string())));
        if i < named { value } else { format!("{value} AS {}", quoted(name)) }
    });
    let items = items.collect::<Vec<_>>().join(", ");
    let mut q = crate::parsed::query(&format!("SELECT {items} FROM (SELECT 1) AS {} ({})", quoted(TERM), columns.join(", ")))?;
    if let SetExpr::Select(s) = &mut *q.body {
        if let Some(TableFactor::Derived { subquery, .. }) = s.from.first_mut().map(|f| &mut f.relation) {
            subquery.body = Box::new(term.clone());
        }
    }
    Ok(*q.body)
}

/// Calls `f` for the recursive query `at` places on, those inside another counted before it goes on, with how many columns its list
/// names and its two terms.
struct Each<'a> {
    asks: Asks,
    at: usize,
    f: &'a mut dyn FnMut(&Asks, usize, &mut SetExpr, &mut SetExpr),
}

impl Each<'_> {
    fn walk(mut self, tree: &mut ast::Statement) { let _ = crate::walk::visit_mut(tree, &mut self); }
}

impl VisitorMut for Each<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        self.asks.enter(q);
        let Some(cte) = self.asks.itself() else { return ControlFlow::Continue(()) };
        let (name, named) = (crate::text::ident(&cte.alias.name), cte.alias.columns.len());
        let SetExpr::SetOperation { op: SetOperator::Union, left, right, .. } = &mut *q.body else { return ControlFlow::Continue(()) };
        if !crate::asks::reads(&**right, &name) {
            return ControlFlow::Continue(());
        }
        if self.at == 0 {
            (self.f)(&self.asks, named, left, right);
            return ControlFlow::Break(());
        }
        self.at -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.asks.leave();
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    /// The first column of `sql`'s answer, and its type.
    async fn answer(sql: &str) -> anyhow::Result<(String, String)> {
        let ctx = crate::engine::session(Default::default(), Default::default());
        let rows = crate::engine::sql(&ctx, sql).await?.collect().await?;
        let mut all = vec![];
        for b in &rows {
            let column = ArrayFormatter::try_new(b.column(0), &FormatOptions::default())?;
            all.extend((0..b.num_rows()).map(|i| column.value(i).to_string()));
        }
        Ok((all.join(" "), rows[0].column(0).data_type().to_string()))
    }

    /// `WITH RECURSIVE r (x, d)` of `first` and, four rows long, of `step`.
    async fn steps(first: &str, step: &str) -> anyhow::Result<(String, String)> {
        answer(&format!("WITH RECURSIVE r (x, d) AS (SELECT {first}, 1 UNION ALL SELECT {step}, d + 1 FROM r WHERE d < 4) SELECT x FROM r ORDER BY d")).await
    }

    fn told(rows: &str, of: &str) -> (String, String) { (rows.to_string(), of.to_string()) }

    #[tokio::test]
    async fn a_column_holds_what_each_step_gives_it() -> anyhow::Result<()> {
        // (each step gives two more places: as many as a division has)
        assert_eq!(steps("1.5", "x * 1.5").await?, told("1.5000000000000000 2.2500000000000000 3.3750000000000000 5.0625000000000000", "Decimal128(38, 16)"));
        // (places that a step adds once)
        assert_eq!(steps("1.5", "x + 0.25").await?, told("1.50 1.75 2.00 2.25", "Decimal128(38, 2)"));
        assert_eq!(steps("1", "x + 0.5").await?, told("1.0 1.5 2.0 2.5", "Decimal128(38, 1)"));
        // (digits before the point)
        assert_eq!(steps("9.5", "x + 1000").await?.0, "9.5 1009.5 2009.5 3009.5");
        assert_eq!(steps("1", "x + arrow_cast(0.5, 'Float64')").await?, told("1.0 1.5 2.0 2.5", "Float64"));
        assert_eq!(steps("NULL", "'a' || d").await?.0, " a1 a2 a3");
        assert_eq!(steps("DATE '2024-01-31'", "CAST(x AS TIMESTAMP) + INTERVAL '1 hour'").await?.0, "2024-01-31T00:00:00 2024-01-31T01:00:00 2024-01-31T02:00:00 2024-01-31T03:00:00");
        Ok(())
    }

    #[tokio::test]
    async fn a_column_whose_steps_fit_keeps_its_type() -> anyhow::Result<()> {
        assert_eq!(steps("1", "x + 1").await?, told("1 2 3 4", "Int64"));
        assert_eq!(steps("arrow_cast(1, 'Int32')", "x + 1").await?, told("1 2 3 4", "Int32"));
        assert_eq!(steps("CAST(100 AS DECIMAL(10, 2))", "CAST(x * 1.05 AS DECIMAL(10, 2))").await?, told("100.00 105.00 110.25 115.76", "Decimal128(10, 2)"));
        assert_eq!(steps("'a'", "x || 'b'").await?.0, "a ab abb abbb");
        Ok(())
    }

    /// A first term that the analyzer types as the planner doesn't, and a step it does.
    #[tokio::test]
    async fn the_analyzers_types_are_the_ones_held() -> anyhow::Result<()> {
        assert_eq!(steps("arrow_cast(5, 'Int32') / 2.0", "x").await?.0, "2.5000000000000000 2.5000000000000000 2.5000000000000000 2.5000000000000000");
        assert_eq!(steps("arrow_cast(5, 'Int32') / 2.0", "x / 2").await?.0, "2.5000000000000000 1.2500000000000000 0.6250000000000000 0.3125000000000000");
        assert_eq!(steps("CASE WHEN 1 = 1 THEN 2 ELSE 0.5 END", "x + 1").await?.0, "2.0 3.0 4.0 5.0");
        Ok(())
    }

    /// The queries around one, those before it, its own names, and several of them.
    #[tokio::test]
    async fn a_recursive_query_is_retyped_where_it_stands() -> anyhow::Result<()> {
        let two = "WITH RECURSIVE a AS (SELECT 0.5 AS half), r AS (SELECT half AS x, 1 AS d FROM a UNION ALL SELECT x * half, d + 1 FROM r, a WHERE d < 3), s AS (SELECT x AS y, 1 AS e FROM r UNION ALL SELECT y * 10, e + 1 FROM s WHERE e < 2)";
        assert_eq!(answer(&format!("{two} SELECT sum(y) FROM s")).await?.0, "9.6250000000000000");
        assert_eq!(answer("SELECT x FROM (WITH RECURSIVE r AS (SELECT 1.5 AS x, 1 AS d UNION ALL SELECT x * 1.5, d + 1 FROM r WHERE d < 3) SELECT * FROM r) AS q WHERE d = 3").await?.0, "3.3750000000000000");
        // (no recursion, whatever the word says)
        assert_eq!(answer("WITH RECURSIVE r AS (SELECT 1.5 AS x UNION ALL SELECT 2.25) SELECT max(x) FROM r").await?.0, "2.25");
        Ok(())
    }
}
