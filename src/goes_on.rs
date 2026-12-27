//! Windows whose new rows go on from each key's last one: a running total or count, a row's place, the least so far, a moving average, the
//! value `n` rows before (`sum(x) OVER (PARTITION BY k ORDER BY at)`, `row_number()`, `lag(x)`), over rows that a table's new ones only
//! add to (`top::grows`, ADR-169).
//!
//! Where each row that came is past its key's last one in the windows' order, no row the view holds changes, and what the new ones are
//! follows from the key's last rows as the view shows them: a total goes on from the last total, a lag reads the last value. So a run reads
//! the rows that came and those few rows of the view, and never the table. A row that came late, before or beside a row of its key's, moves
//! every row after it: its run works the keys out again from the table (`rerun.rs`), as one after an update or a delete does.
use crate::top::{grows, other, peeled, shown, under, Top};
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use datafusion::arrow::compute::{concat_batches, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion::logical_expr::{case, cast, col, ident, lit, AggregateUDF, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, SortExpr, Window, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The most of a key's last rows that a run reads for its new ones: a lag or a frame that reaches farther back is worked out by key.
const FARTHEST: usize = 100;

/// What a view's next run adds to the last one's rows, while rows are only added to its table.
#[derive(Debug, PartialEq)]
pub enum Adds {
    /// Rows among each key's first (`top.rs`).
    First(Top),
    /// Rows that go on from each key's last one.
    On(GoesOn),
}

impl Adds {
    /// What a run of a view, its query planned as `plan` (unoptimized), adds, if it may be kept so.
    pub fn of(plan: &LogicalPlan) -> Option<Adds> { Top::of(plan).map(Adds::First).or_else(|| GoesOn::of(plan).map(Adds::On)) }

    /// The view's columns that say which key a row is of.
    pub fn by(&self) -> &[String] {
        match self {
            Adds::First(t) => &t.by,
            Adds::On(g) => &g.by,
        }
    }

    /// How the view is kept from the change, as `pondra.flows` says it.
    pub fn said(&self) -> String {
        match self {
            Adds::First(t) => t.said(),
            Adds::On(g) if g.by.is_empty() => "its new rows go on from its last one (one that comes late, before a row it has, runs it whole)".into(),
            Adds::On(_) => "each key's new rows go on from its last one (one that comes late, before a row of its key's, works the key out again)".into(),
        }
    }
}

/// What a view of such windows goes on from.
#[derive(Debug, PartialEq)]
pub struct GoesOn {
    /// The view's columns that are the windows' PARTITION BY, and those that are their ORDER BY.
    pub by: Vec<String>,
    pub order: Vec<(String, SortOptions)>,
    /// The column that shows a row's place in its key (`row_number()`): which of two rows tied in the order is the later.
    nth: Option<String>,
    /// Whether tied rows are all alike to its windows, each answered to the end of its ties (`RANGE`, a window's own frame).
    tied: bool,
    /// How many of a key's last rows the new ones read.
    pub back: usize,
    /// What each window reads of them.
    reads: Vec<Reads>,
}

/// What a window reads of a key's last rows, by the view's column that shows it.
#[derive(Debug, PartialEq)]
enum Reads {
    /// Its own answer in the last one.
    Answer(String),
    /// Its argument in the last `n` (None: it counts rows).
    Rows(usize, Option<String>),
}

impl GoesOn {
    /// What `plan` (a view's query, unoptimized) goes on from: projections over windows of one PARTITION BY and ORDER BY, whose columns the
    /// view shows as they are, and each window's answer or argument too. None for any other query.
    fn of(plan: &LogicalPlan) -> Option<GoesOn> {
        let (top, node, win) = windows(plan)?;
        grows(&win.input, None).then_some(())?;
        let (rows, width) = (win.input.schema(), win.input.schema().fields().len());
        let column = |e: &Expr| shown(top, node, rows.index_of_column(e.try_as_col()?).ok()?);
        let all = win.window_expr.iter().map(window).collect::<Option<Vec<_>>>()?;
        let one = &all.first()?.params;
        let by = one.partition_by.iter().map(column).collect::<Option<Vec<_>>>()?;
        let order = one.order_by.iter().map(|s| Some((column(&s.expr)?, sorts(s)))).collect::<Option<Vec<_>>>()?;
        (!order.is_empty()).then_some(())?;
        let reads = all.iter().enumerate().map(|(i, w)| {
            let p = &w.params;
            // (a float's total depends on the order its values are added in: one run whole may give another)
            let exact = !matches!(w.fun.name(), "sum" | "avg") || p.args.iter().all(|x| x.get_type(rows).is_ok_and(|t| t.is_integer() || t.is_decimal()));
            (p.partition_by == one.partition_by && p.order_by == one.order_by && exact && !p.args.iter().any(other)).then_some(())?;
            Some(match reaches(w)? {
                None => Reads::Answer(shown(top, node, width + i)?),
                Some(n) => Reads::Rows(n, match p.args.first()? {
                    x @ Expr::Column(_) => Some(column(x)?),
                    _ => None, // (`count(*)`)
                }),
            })
        });
        let reads = reads.collect::<Option<Vec<_>>>()?;
        let back = reads.iter().map(|r| if let Reads::Rows(n, _) = r { *n } else { 1 }).max()?;
        let nth = all.iter().zip(&reads).find_map(|(w, r)| if let (true, Reads::Answer(c)) = (w.fun.name() == "row_number", r) { Some(c.clone()) } else { None });
        let tied = all.iter().zip(&reads).all(|(w, r)| matches!(r, Reads::Answer(_)) && w.fun.name() != "row_number" && w.params.window_frame.units != WindowFrameUnits::Rows);
        Some(GoesOn { by, order, nth, tied, back, reads })
    }

    /// The rows under the windows of `plan`, a view that goes on, as `next` reads them: their own columns `c0`, `c1`… and each window's
    /// argument `a0`, `a1`…
    pub fn came(&self, plan: &LogicalPlan) -> Result<Vec<Expr>> {
        let (_, _, win) = windows(plan).context("windows")?;
        let rows = win.input.schema();
        let mut out = rows.iter().enumerate().map(|(i, c)| Expr::from(c).alias(format!("c{i}"))).collect::<Vec<_>>();
        for (j, r) in self.reads.iter().enumerate() {
            let w = window(&win.window_expr[j]).context("a window")?;
            let x = w.params.args.first().cloned();
            out.push(match (r, x) {
                (Reads::Answer(_), x) if counts(&w) => match x {
                    Some(Expr::Literal(v, _)) if v.is_null() => lit(0_i64),
                    Some(x) if !matches!(x, Expr::Literal(..)) => case(x.is_null()).when(lit(true), lit(0_i64)).otherwise(lit(1_i64))?,
                    _ => lit(1_i64), // (a row's place, `count(*)`)
                },
                (Reads::Answer(_), Some(x)) => cast(x, self.answers(win, j)),
                (_, Some(x)) => x,
                (_, None) => bail!("{} of nothing", w.fun.name()),
            }.alias(format!("a{j}")));
        }
        Ok(out)
    }

    /// The type of window `j`'s answer.
    fn answers(&self, win: &Window, j: usize) -> DataType { win.schema.field(win.input.schema().fields().len() + j).data_type().clone() }

    /// Each key's last rows of `view` (a plan of its rows, by its own columns), `back` of them, shaped as `came`'s: NULL for a column no
    /// window reads; and `nth`, 1 a key's last. (One row more where a tie matters and nothing says which of two is the later: `both` looks
    /// for one.)
    pub fn last(&self, plan: &LogicalPlan, view: LogicalPlan) -> Result<LogicalPlan> {
        let (_, _, win) = windows(plan).context("windows")?;
        let (at, names) = (self.places(win)?, self.by.iter().chain(self.order.iter().map(|(c, _)| c)).collect::<Vec<_>>());
        let backwards = || match &self.nth {
            Some(c) => vec![ident(c).sort(false, false)],
            None => self.order.iter().map(|(c, o)| ident(c).sort(o.descending, !o.nulls_first)).collect::<Vec<SortExpr>>(),
        };
        let (nth, back) = ("__nth", self.back + usize::from(self.ties_matter()));
        let last = match self.by.is_empty() {
            true => {
                let cut = LogicalPlanBuilder::from(view).sort_with_limit(backwards(), Some(back))?.build()?;
                ranked(cut, vec![], backwards(), nth)?
            }
            false => ranked(view, self.by.iter().map(ident).collect(), backwards(), nth)?,
        };
        let last = LogicalPlanBuilder::from(last).filter(ident(nth).lt_eq(lit(back as u64)))?;
        let mut out = vec![];
        for (i, f) in win.input.schema().fields().iter().enumerate() {
            out.push(match at.iter().position(|a| *a == i) {
                Some(p) => ident(names[p]),
                None => lit(ScalarValue::try_from(f.data_type())?),
            }.alias(format!("c{i}")));
        }
        for (j, r) in self.reads.iter().enumerate() {
            out.push(match r {
                // (the last one's alone: the total so far)
                Reads::Answer(c) if window(&win.window_expr[j]).is_some_and(|w| w.fun.name() != "first_value") => case(ident(nth)).when(lit(1_u64), ident(c)).end()?,
                Reads::Answer(c) | Reads::Rows(_, Some(c)) => ident(c),
                Reads::Rows(_, None) => lit(1_i64),
            }.alias(format!("a{j}")));
        }
        out.push(cast(ident(nth), DataType::Int64).alias("nth"));
        Ok(last.project(out)?.build()?)
    }

    /// Whether the windows' answers depend on which of two tied rows is the later, and no column says it.
    fn ties_matter(&self) -> bool { !self.tied && self.nth.is_none() }

    /// Where the PARTITION BY's columns, then the ORDER BY's, are among the rows under the windows.
    fn places(&self, win: &Window) -> Result<Vec<usize>> {
        let one = window(&win.window_expr[0]).context("a window")?.params;
        let columns = one.partition_by.iter().chain(one.order_by.iter().map(|s| &s.expr));
        columns.map(|e| Ok(win.input.schema().index_of_column(e.try_as_col().context("a column")?)?)).collect()
    }

    /// The keys of `came`, by the view's names.
    pub fn keys(&self, plan: &LogicalPlan, came: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
        let (_, _, win) = windows(plan).context("windows")?;
        let at = &self.places(win)?[..self.by.len()];
        came.iter().map(|b| {
            let fields = at.iter().zip(&self.by).map(|(i, c)| Field::new(c, b.schema().field(*i).data_type().clone(), true).with_metadata(b.schema().field(*i).metadata().clone()));
            Ok(RecordBatch::try_new(Arc::new(Schema::new(fields.collect::<Vec<_>>())), at.iter().map(|i| b.column(*i).clone()).collect())?)
        }).collect()
    }

    /// `came` and `last` as one set of rows, where each row that came is past every one of its key's in `last`, and none of those are tied
    /// where it matters; else None. Each with its `turn`, which orders tied rows: `last`'s below 0, the earlier the lower, and 0 those that came.
    pub fn both(&self, plan: &LogicalPlan, came: &[RecordBatch], last: &[RecordBatch]) -> Result<Option<Vec<RecordBatch>>> {
        let (_, _, win) = windows(plan).context("windows")?;
        let Some(first) = came.first() else { return Ok(None) };
        let schema = Arc::new(Schema::new(first.schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()));
        let fit = |bs: &[RecordBatch]| -> Result<RecordBatch> {
            let fitted = bs.iter().map(|b| {
                let columns = b.columns().iter().zip(schema.fields()).map(|(c, f)| Ok(crate::query::strict(c, f.data_type())?)).collect::<Result<Vec<_>>>()?;
                Ok(RecordBatch::try_new(schema.clone(), columns)?)
            });
            Ok(concat_batches(&schema, &fitted.collect::<Result<Vec<_>>>()?)?)
        };
        let before = last.iter().flat_map(|b| b.columns()[b.num_columns() - 1].as_primitive::<Int64Type>().values().iter().map(|n| -n)).collect::<Vec<_>>();
        let (came, last) = (fit(came)?, fit(last)?);
        let at = self.places(win)?;
        let (keys, places) = at.split_at(self.by.len());
        // (a key's as `=` has them, the others as ORDER BY does)
        let key = |b: &RecordBatch| keys.iter().map(|&i| Ok(crate::sql_order::one_spelling(schema.field(i), b.column(i))?)).collect::<Result<Vec<_>>>();
        let place = |b: &RecordBatch| places.iter().map(|&i| Ok(crate::sql_order::order_key(schema.field(i), b.column(i))?)).collect::<Result<Vec<_>>>();
        let (k, k_last) = compared(key(&came)?, key(&last)?, &vec![SortOptions::default(); keys.len()], [came.num_rows(), last.num_rows()])?;
        let (o, o_last) = compared(place(&came)?, place(&last)?, &self.order.iter().map(|(_, s)| *s).collect::<Vec<_>>(), [came.num_rows(), last.num_rows()])?;
        let mut farthest: HashMap<&[u8], &[u8]> = HashMap::new();
        let mut seen = HashSet::new();
        for (k, o) in k_last.iter().zip(&o_last) {
            if self.ties_matter() && !seen.insert((k, o)) {
                return Ok(None);
            }
            let far = farthest.entry(k).or_insert(o);
            *far = (*far).max(o);
        }
        if !k.iter().zip(&o).all(|(k, o)| farthest.get(&k[..]).is_none_or(|far| &o[..] > *far)) {
            return Ok(None);
        }
        let turned = Arc::new(Schema::new(schema.fields().iter().map(|f| f.as_ref().clone()).chain([Field::new("turn", DataType::Int64, false)]).collect::<Vec<_>>()));
        let turn = |b: RecordBatch, turns: Vec<i64>| -> Result<RecordBatch> {
            let turns = Arc::new(Int64Array::from(turns)) as ArrayRef;
            Ok(RecordBatch::try_new(turned.clone(), b.columns().iter().cloned().chain([turns]).collect())?)
        };
        let new = vec![0; came.num_rows()];
        Ok(Some(vec![turn(last, before)?, turn(came, new)?]))
    }

    /// The view's new rows: `plan` over the rows `both`, its windows as they are but for a place and a count, which go on as sums of ones.
    /// `sum`: the query's own.
    pub fn next(&self, plan: &LogicalPlan, both: LogicalPlan, sum: &Arc<AggregateUDF>) -> Result<LogicalPlan> {
        let (top, node, win) = windows(plan).context("windows")?;
        let (rows, width) = (win.input.schema(), win.input.schema().fields().len());
        let of = |e: &Expr| -> Result<Expr> { Ok(col(format!("c{}", rows.index_of_column(e.try_as_col().context("a column")?)?))) };
        let mut answers = vec![];
        for (j, r) in self.reads.iter().enumerate() {
            let w = window(&win.window_expr[j]).context("a window")?;
            let mut p: WindowFunctionParams = w.params.clone();
            p.partition_by = p.partition_by.iter().map(of).collect::<Result<_>>()?;
            for s in &mut p.order_by {
                s.expr = of(&s.expr)?;
            }
            p.order_by.push(col("turn").sort(true, false)); // (no two rows that came are told apart by it: a tie of theirs stays one)
            let mut fun = w.fun.clone();
            if matches!(r, Reads::Answer(_)) && counts(&w) {
                if w.fun.name() == "row_number" {
                    p.window_frame = WindowFrame::new_bounds(WindowFrameUnits::Rows, WindowFrameBound::Preceding(ScalarValue::UInt64(None)), WindowFrameBound::CurrentRow);
                }
                (fun, p.args) = (WindowFunctionDefinition::AggregateUDF(sum.clone()), vec![col(format!("a{j}"))]);
            } else {
                p.args[0] = col(format!("a{j}"));
            }
            answers.push(Expr::WindowFunction(Box::new(WindowFunction { fun, params: p })).alias(format!("w{j}")));
        }
        let new = LogicalPlanBuilder::from(both).window(answers)?.filter(col("turn").eq(lit(0_i64)))?;
        let shown = win.schema.iter().enumerate().map(|(i, (q, f))| match i.checked_sub(width) {
            None => col(format!("c{i}")).alias_qualified(q.cloned(), f.name()),
            Some(j) => cast(col(format!("w{j}")), self.answers(win, j)).alias_qualified(q.cloned(), f.name()),
        });
        over(top, node, &new.project(shown.collect::<Vec<_>>())?.build()?)
    }
}

/// `plan` without its last ORDER BY, the windows under its projections and aliases, and those windows as one.
fn windows(plan: &LogicalPlan) -> Option<(&LogicalPlan, &LogicalPlan, &Window)> {
    let top = peeled(plan);
    let node = under(top)?;
    let LogicalPlan::Window(win) = node else { return None };
    Some((top, node, win))
}

/// The rows that the windows of `plan`, a view that goes on, read.
pub fn beneath(plan: &LogicalPlan) -> Option<&LogicalPlan> { windows(plan).map(|(_, _, w)| w.input.as_ref()) }

/// The window function `e` is, under its aliases, when it reads its frame's rows as they are.
fn window(e: &Expr) -> Option<WindowFunction> {
    let Expr::WindowFunction(w) = e.clone().unalias_nested().data else { return None };
    let p = &w.params;
    (p.filter.is_none() && !p.distinct && p.null_treatment.is_none()).then_some(*w)
}

/// How many rows before a new one `w` reads, by its argument; None where it goes on from its answer in the last one. (No answer: neither.)
fn reaches(w: &WindowFunction) -> Option<Option<usize>> {
    let (p, f) = (&w.params, &w.params.window_frame);
    let literal = |v: &ScalarValue| match v.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(Some(n)) => usize::try_from(n).ok().filter(|n| (1..=FARTHEST).contains(n)),
        _ => None,
    };
    match (w.fun.name(), &p.args[..]) {
        ("row_number", []) => Some(None),
        ("lag", [Expr::Column(_)]) => Some(Some(1)),
        ("lag", [Expr::Column(_), Expr::Literal(n, _)] | [Expr::Column(_), Expr::Literal(n, _), Expr::Literal(..)]) => Some(Some(literal(n)?)),
        (name @ ("count" | "sum" | "avg" | "min" | "max" | "first_value"), [x]) if matches!(f.end_bound, WindowFrameBound::CurrentRow) => match (&f.start_bound, f.units, x) {
            (WindowFrameBound::Preceding(n), _, _) if n.is_null() && name != "avg" => Some(None),
            (WindowFrameBound::Preceding(n), WindowFrameUnits::Rows, Expr::Column(_)) => Some(Some(literal(n)?)),
            (WindowFrameBound::Preceding(n), WindowFrameUnits::Rows, Expr::Literal(v, _)) if name == "count" && !v.is_null() => Some(Some(literal(n)?)),
            _ => None,
        },
        _ => None,
    }
}

/// Whether `w` counts rows, or values.
fn counts(w: &WindowFunction) -> bool { matches!(w.fun.name(), "row_number" | "count") }

fn sorts(s: &SortExpr) -> SortOptions { SortOptions { descending: !s.asc, nulls_first: s.nulls_first } }

/// `rows` with each one's place from its key's last, 1 the last (`backwards`), as the column `nth`.
fn ranked(rows: LogicalPlan, by: Vec<Expr>, backwards: Vec<SortExpr>, nth: &str) -> Result<LogicalPlan> {
    use datafusion::logical_expr::ExprFunctionExt;
    let place = datafusion::functions_window::expr_fn::row_number().partition_by(by).order_by(backwards).build()?.alias(nth);
    Ok(LogicalPlanBuilder::from(rows).window([place])?.build()?)
}

/// `top` with `new` in the place of `node`, a node under its projections and aliases.
fn over(top: &LogicalPlan, node: &LogicalPlan, new: &LogicalPlan) -> Result<LogicalPlan> {
    if std::ptr::eq(top, node) {
        return Ok(new.clone());
    }
    Ok(top.with_new_exprs(top.expressions(), vec![over(top.inputs()[0], node, new)?])?)
}

/// Two sets of rows' columns, each row as bytes that compare as its values do.
fn compared(a: Vec<ArrayRef>, b: Vec<ArrayRef>, options: &[SortOptions], rows: [usize; 2]) -> Result<(Vec<Vec<u8>>, Vec<Vec<u8>>)> {
    if a.is_empty() {
        return Ok((vec![vec![]; rows[0]], vec![vec![]; rows[1]]));
    }
    let c = RowConverter::new(a.iter().zip(options).map(|(a, o)| SortField::new_with_options(a.data_type().clone(), *o)).collect())?;
    let of = |columns: &[ArrayRef]| -> Result<Vec<Vec<u8>>> { Ok(c.convert_columns(columns)?.iter().map(|r| r.data().to_vec()).collect()) };
    Ok((of(&a)?, of(&b)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::prelude::SessionContext;

    /// `name` in `ctx`: rows of numbers, a column a name of `columns`.
    fn table(ctx: &SessionContext, name: &str, columns: &str, rows: &[&[i64]]) -> RecordBatch {
        let all = columns.split(' ').enumerate().map(|(i, c)| (c, Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r[i]))) as ArrayRef));
        let b = RecordBatch::try_from_iter(all).unwrap();
        ctx.register_batch(name, b.clone()).unwrap();
        b
    }

    async fn planned(sql: &str) -> LogicalPlan {
        let ctx = SessionContext::new();
        table(&ctx, "t", "k at n", &[]);
        ctx.sql(sql).await.unwrap().into_unoptimized_plan()
    }

    /// Which windows go on, from what, and how far back they read.
    #[tokio::test]
    async fn what_goes_on() {
        let of = async |sql: &str| GoesOn::of(&planned(sql).await).map(|g| (g.by.join(" "), g.order.iter().map(|o| o.0.clone()).collect::<Vec<_>>().join(" "), g.back, g.ties_matter()));
        let some = |by: &str, order: &str, back, ties| Some((by.to_string(), order.to_string(), back, ties));
        assert_eq!(of("SELECT *, sum(n) OVER (PARTITION BY k ORDER BY at) AS s FROM t").await, some("k", "at", 1, false));
        assert_eq!(of("SELECT *, sum(n) OVER (PARTITION BY k ORDER BY at ROWS UNBOUNDED PRECEDING) AS s FROM t").await, some("k", "at", 1, true));
        assert_eq!(of("SELECT *, row_number() OVER w AS r, lag(n, 4) OVER w AS l FROM t WINDOW w AS (PARTITION BY k ORDER BY at)").await, some("k", "at", 4, false));
        assert_eq!(of("SELECT at, k, n - lag(n) OVER (ORDER BY at, k) AS up, n FROM t ORDER BY at").await, some("", "at k", 1, true));
        assert_eq!(of("SELECT at, n, avg(n) OVER (ORDER BY at ROWS 6 PRECEDING) AS week FROM t WHERE k > 1").await, some("", "at", 6, true));
        for sql in [
            "SELECT k, sum(n) OVER (PARTITION BY k ORDER BY at) AS s FROM t",             // (the order isn't shown)
            "SELECT k, at, 2 * sum(n) OVER (PARTITION BY k ORDER BY at) AS s FROM t",     // (nor the total)
            "SELECT k, at, lag(n) OVER (PARTITION BY k ORDER BY at) AS s FROM t",         // (nor what the lag reads)
            "SELECT *, sum(n) OVER (PARTITION BY k) AS s FROM t",                         // (a new row changes the others)
            "SELECT *, sum(n) OVER (PARTITION BY k ORDER BY at ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS s FROM t",
            "SELECT *, sum(n) OVER (PARTITION BY k ORDER BY at RANGE 10 PRECEDING) AS s FROM t", // (how many rows that is isn't known)
            "SELECT *, sum(n) FILTER (WHERE n > 1) OVER (PARTITION BY k ORDER BY at) AS s FROM t",
            "SELECT *, sum(n::DOUBLE) OVER (PARTITION BY k ORDER BY at) AS s FROM t",
            "SELECT *, avg(n) OVER (PARTITION BY k ORDER BY at) AS s FROM t",
            "SELECT *, lag(n, 101) OVER (PARTITION BY k ORDER BY at) AS s FROM t",
            "SELECT *, rank() OVER (PARTITION BY k ORDER BY at) AS s FROM t",
            "SELECT * FROM (SELECT *, sum(n) OVER (PARTITION BY k ORDER BY at) AS s FROM t) WHERE s > 3",
            "SELECT k, at, count(*) AS n, sum(count(*)) OVER (PARTITION BY k ORDER BY at) AS s FROM t GROUP BY k, at",
        ] {
            assert_eq!(of(sql).await, None, "{sql}");
        }
    }

    /// New rows go on from the later of two tied rows: the one its place says; where none says it, and it matters, they don't go on.
    #[tokio::test]
    async fn a_tie_at_a_keys_last_rows() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        table(&ctx, "t", "k at n", &[&[1, 7, 100], &[2, 5, 50], &[1, 8, 1000]]); // (what came)
        table(&ctx, "v", "k at n s r l", &[&[1, 6, 5, 9, 3, 4], &[1, 5, 0, 0, 1, 0], &[1, 6, 4, 4, 2, 0], &[2, 4, 7, 7, 1, 0]]); // (the view: 1's last two are tied)
        let on = async |select: &str| -> Option<String> {
            let plan = ctx.sql(&format!("SELECT * FROM (SELECT k, at, n, {select} FROM t WINDOW w AS (PARTITION BY k ORDER BY at)) ORDER BY k, at")).await.unwrap().into_unoptimized_plan();
            let g = GoesOn::of(&plan).unwrap();
            let rows = async |p: LogicalPlan| ctx.execute_logical_plan(p).await.unwrap().collect().await.unwrap();
            let came = rows(LogicalPlanBuilder::from(beneath(&plan).unwrap().clone()).project(g.came(&plan).unwrap()).unwrap().build().unwrap()).await;
            let last = rows(g.last(&plan, ctx.table("v").await.unwrap().into_unoptimized_plan()).unwrap()).await;
            let both = ctx.read_batches(g.both(&plan, &came, &last).unwrap()?).unwrap().into_unoptimized_plan();
            let mut new = rows(g.next(&plan, both, &datafusion::execution::FunctionRegistry::udaf(&ctx, "sum").unwrap()).unwrap()).await;
            new.retain(|b| b.num_rows() > 0);
            let new = concat_batches(&new[0].schema(), &new).unwrap();
            let mut lines = (0..new.num_rows()).map(|i| (3..new.num_columns()).map(|c| datafusion::arrow::util::display::array_value_to_string(new.column(c), i).unwrap()).collect::<Vec<_>>().join(" ")).collect::<Vec<_>>();
            lines.sort();
            Some(lines.join(", "))
        };
        assert_eq!(on("sum(n) OVER w AS s").await.as_deref(), Some("109, 1109, 57"));
        assert_eq!(on("row_number() OVER w AS r, lag(n) OVER w AS l").await.as_deref(), Some("2 7, 4 5, 5 100"));
        assert_eq!(on("row_number() OVER w AS r, lag(n) OVER w AS l, lag(n, 2) OVER w AS m, count(NULL) OVER w AS s").await.as_deref(), Some("2 7  7, 4 5 4 9, 5 100 5 9"), "the tied ones in their places' order; a count of nothing adds none");
        assert_eq!(on("lag(n) OVER w AS l").await, None);
        assert_eq!(on("sum(n) OVER (PARTITION BY k ORDER BY at ROWS UNBOUNDED PRECEDING) AS s").await, None);
    }
}
