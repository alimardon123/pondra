//! The types of a recursive query's columns. DataFusion gives each the type its first term has as the SQL planner reads it, and casts
//! what a step gives to that, without a word: `SELECT 1000.00 AS bal UNION ALL SELECT bal * 1.01 …` rounded each month's balance to
//! two places, where a NUMERIC of Postgres's has every digit. And a column that the analyzer gives another type than the planner did
//! (`v / 2.0`, a CASE of whole numbers and decimals) was refused as the query began to run, its working table of the one and its
//! rows of the other.
//!
//! So a recursive query of either kind (`needed`) is planned once more, each term cast to a type that holds what both give (`typed`):
//! a DECIMAL that no declaration gives its digits (`undeclared`) has the places a step gives, up to `PLACES` where each step gives
//! more, an item of a list too, and an untyped NULL is whatever a step gives. Any other column keeps its first term's type, and
//! what a step gives is cast to it, as DuckDB does: a whole number, a DECIMAL(10, 2), a DATE. (Postgres refuses those by 42804.)

use crate::asks::Asks;
use crate::text::{print, quoted};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DFSchema, DataFusionError};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Distinct, Expr, ExprSchemable, LogicalPlan};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, Query, SetExpr, SetOperator, TableFactor, VisitorMut};
use std::ops::ControlFlow;
use std::sync::Arc;

/// The places a column's DECIMAL has where each step gives more than the one before (`x * 1.01`): as many as a division gives.
const PLACES: i8 = 16;

/// What a term that `typed` cast is called inside its casts.
const TERM: &str = "__pondra_term";

/// Whether `sql` may have a recursive query, and none that `typed` wrote.
pub(crate) fn wanted(sql: &str) -> bool { crate::text::has_word_ci(sql, &["recursive"]) && !sql.contains(TERM) }

/// Whether what a query was `planned` as has a recursive query with a column that its steps lose something of (`room`), or whose type
/// the analyzer doesn't leave as it is in either term; or it was refused since a step's text is no cast to its first term's NULL.
pub(crate) fn needed(state: &SessionState, planned: &Result<LogicalPlan, DataFusionError>) -> bool {
    let plan = match planned {
        Ok(plan) => plan,
        Err(e) => return e.strip_backtrace().ends_with("to Null"),
    };
    let other = |term: &LogicalPlan, held: &DFSchema| analyzed(state, term.clone()).is_ok_and(|types| types.iter().ne(held.fields().iter().map(|f| f.data_type())));
    crate::optimize::any_step(plan, &mut |p| match p {
        LogicalPlan::RecursiveQuery(r) => cut(&r.static_term, &r.recursive_term) || other(&r.static_term, r.static_term.schema()) || other(&r.recursive_term, r.static_term.schema()),
        _ => false,
    })
}

/// Whether an item of `step`, a recursive term cast to its query's types, `first`'s, is cast to a type that has room to grow and
/// doesn't hold it.
fn cut(first: &LogicalPlan, step: &LogicalPlan) -> bool {
    let LogicalPlan::Projection(p) = step else { return false };
    p.expr.iter().enumerate().any(|(i, e)| match e.clone().unalias() {
        Expr::Cast(c) => c.expr.get_type(p.input.schema()).is_ok_and(|from| loses(&from, c.field.data_type()) && (c.field.data_type().is_null() || undeclared(first, i))),
        _ => false,
    })
}

/// The type of the items of `t`, a list's, of theirs where they are lists; `t` itself for any other type.
fn item(t: &DataType) -> &DataType {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => item(f.data_type()),
        t => t,
    }
}

/// `list`, a list's type, with items of type `of` where its own were (`item`); `of` where it is none.
fn list_of(list: &DataType, of: DataType) -> DataType {
    match list {
        DataType::List(f) => DataType::List(Arc::new(f.as_ref().clone().with_data_type(list_of(f.data_type(), of)))),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(f.as_ref().clone().with_data_type(list_of(f.data_type(), of)))),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(Arc::new(f.as_ref().clone().with_data_type(list_of(f.data_type(), of))), *n),
        _ => of,
    }
}

/// Whether a value of type `from` is more than an untyped NULL's type has, or may have a digit, or a list's item one, that a DECIMAL
/// of type `to` doesn't.
fn loses(from: &DataType, to: &DataType) -> bool {
    match (digits(item(from)), digits(item(to))) {
        _ if to.is_null() => !from.is_null(),
        (Some(from), Some(place)) => item(to).is_decimal() && (from.0 > place.0 || from.1 > place.1),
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

/// Whether column `i` of `plan` is, where it is a DECIMAL, a NUMERIC of Postgres's with no digits of its own: a written number, or
/// one that is worked out. A table's column has those it was declared with and a cast those it says, but for a plain NUMERIC's.
fn undeclared(plan: &LogicalPlan, i: usize) -> bool {
    const NUMERIC: DataType = DataType::Decimal128(38, 10);
    fn made(e: &Expr, input: &LogicalPlan) -> bool {
        match e {
            Expr::Alias(a) => made(&a.expr, input),
            Expr::Column(c) => input.schema().maybe_index_of_column(c).is_some_and(|i| undeclared(input, i)),
            Expr::Cast(_) | Expr::TryCast(_) => false,
            _ => true,
        }
    }
    use LogicalPlan as P;
    let within = |p: &Arc<LogicalPlan>| undeclared(p, i);
    let columns = |p: &Arc<LogicalPlan>| p.schema().fields().len();
    *item(plan.schema().field(i).data_type()) == NUMERIC || match plan {
        P::Projection(p) => made(&p.expr[i], &p.input),
        P::Aggregate(a) => a.group_expr.get(i).is_none_or(|e| made(e, &a.input)),
        P::Window(w) => i >= columns(&w.input) || within(&w.input),
        P::Join(j) if i >= columns(&j.left) => undeclared(&j.right, i - columns(&j.left)),
        P::Join(j) => within(&j.left),
        P::Values(v) => v.values.iter().any(|row| made(&row[i], plan)),
        P::Union(u) => u.inputs.iter().any(within),
        P::Filter(_) | P::Sort(_) | P::Limit(_) | P::SubqueryAlias(_) | P::Distinct(Distinct::All(_)) => plan.inputs().into_iter().all(|p| undeclared(p, i)),
        _ => false,
    }
}

/// The most places a column has in the end whose first term is of type `first`, one that may grow: six digits more than that has
/// before its point are left for what the steps make of it.
fn most(first: &DataType) -> i8 { digits(item(first)).map_or(0, |(before, had)| (32 - before).clamp(had as i16, PLACES.max(had) as i16) as i8) }

/// The type of a column that is of type `held` so far, where a step gives it values of type `step`. `most`: the places it may have
/// in the end, none for one whose digits are declared; `again`: its places grew before.
fn room(held: &DataType, step: &DataType, most: Option<i8>, again: bool) -> DataType {
    match (digits(item(held)), digits(item(step)), most) {
        _ if !loses(step, held) => held.clone(),
        _ if held.is_null() => step.clone(),
        (Some((_, had)), Some((_, places)), Some(most)) => list_of(held, DataType::Decimal128(38, if places <= had { had } else { had.max(if again { most } else { places.min(most) }) })),
        _ => held.clone(),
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
        let most: Vec<_> = held.iter().zip(&first.undeclared).map(|(first, free)| free.then(|| most(first))).collect();
        for round in 0..5 {
            let now = own.cast(&held, &first, None)?;
            now.put(tree, at);
            let step = types(state, &Terms::of(tree, at).expect("a recursive query is still there").step).await?;
            anyhow::ensure!(step.analyzed.len() == held.len(), "the terms differ in their columns"); // (the planner's to refuse)
            let next: Vec<_> = held.iter().zip(&step.analyzed).zip(&most).map(|((held, step), most)| room(held, step, *most, round > 0)).collect();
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
    /// Which of them have no digits declared (`undeclared`).
    undeclared: Vec<bool>,
}

async fn types(state: &SessionState, sql: &str) -> anyhow::Result<Types> {
    let plan = crate::engine::probed(state, sql).await?;
    let fields = plan.schema().fields().clone();
    Ok(Types { names: fields.iter().map(|f| f.name().clone()).collect(), planned: fields.iter().map(|f| f.data_type().clone()).collect(), undeclared: (0..fields.len()).map(|i| undeclared(&plan, i)).collect(), analyzed: analyzed(state, plan)? })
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
        // (digits before the point)
        assert_eq!(steps("9.5", "x + 1000").await?.0, "9.5 1009.5 2009.5 3009.5");
        // (and room for them, where the first has many)
        assert_eq!(steps("123456789012345678901234.5", "x * 10.0").await?, told("123456789012345678901234.50000000 1234567890123456789012345.00000000 12345678901234567890123450.00000000 123456789012345678901234500.00000000", "Decimal128(38, 8)"));
        // (a plain NUMERIC, and one worked out from a declared one)
        assert_eq!(steps("CAST(1.5 AS NUMERIC)", "x * 1.5").await?.0, "1.5000000000000000 2.2500000000000000 3.3750000000000000 5.0625000000000000");
        assert_eq!(steps("CAST(1.5 AS DECIMAL(10, 1)) * 1", "x + 0.25").await?.0, "1.50 1.75 2.00 2.25");
        assert_eq!(steps("[1.5]", "[x[1] * 1.5]").await?.0, "[1.5000000000000000] [2.2500000000000000] [3.3750000000000000] [5.0625000000000000]");
        assert_eq!(steps("NULL", "'a' || d").await?.0, " a1 a2 a3");
        Ok(())
    }

    #[tokio::test]
    async fn a_column_whose_steps_fit_keeps_its_type() -> anyhow::Result<()> {
        assert_eq!(steps("1", "x + 1").await?, told("1 2 3 4", "Int64"));
        assert_eq!(steps("arrow_cast(1, 'Int32')", "x + 1").await?, told("1 2 3 4", "Int32"));
        assert_eq!(steps("CAST(100 AS DECIMAL(10, 2))", "CAST(x * 1.05 AS DECIMAL(10, 2))").await?, told("100.00 105.00 110.25 115.76", "Decimal128(10, 2)"));
        assert_eq!(steps("'a'", "x || 'b'").await?.0, "a ab abb abbb");
        // (declared, or no DECIMAL: as DuckDB has them, each step cast to it)
        assert_eq!(steps("1", "x * 1.5").await?, told("1 2 3 5", "Int64"));
        assert_eq!(steps("CAST(100 AS DECIMAL(10, 2))", "x * 1.05").await?, told("100.00 105.00 110.25 115.76", "Decimal128(10, 2)"));
        assert_eq!(steps("1.5", "x + arrow_cast(0.25, 'Float64')").await?.1, "Decimal128(2, 1)");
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
