//! A view that counts distinct values, kept from the rows its table gained and lost (ADR-145).
//!
//! `SELECT day, count(*), count(DISTINCT user) … GROUP BY day`: the rows of a commit add to a count and to a sum, but whether a
//! user is new to the day is in the rows before them. So a run worked every group that a commit touched out again from all of
//! its rows (`rerun`), ten million of them for a thousand that came.
//!
//! What it has to learn is less: of each pair of a group and a value that came or went, how many rows the table has now. One read
//! says so, of the table's rows of those pairs and of the columns a pair is made of. Nothing is kept beside the view: a table of
//! every pair would be written by each commit, and be as big as the table where most are new.
//!
//! With what came and what went, that says how many it had before, so whether the pair is new, or gone, or neither. The group's
//! answers are then what they were and this, added up as a view that merges adds its own (`query::latest_sql`): counts and sums, and,
//! where nothing went, the least and greatest. It holds only if the view's rows are the table's as of its last run exactly, so such a
//! view's runs read it so, and leave a mark that says it (`rerun::exact_mark`). A view with an aggregate of any other kind, or one whose
//! least row went, has its groups worked out from the table as before.
use crate::store::{Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::{Aggregate, Expr, ExprFunctionExt, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::{lit, when};
use std::collections::BTreeMap;
use std::sync::Arc;

/// A run is kept from the rows that came where they are at most one in as many of its table's for each expression counted: finding
/// their pairs reads the table's columns of each, where working their groups out reads the groups' rows once.
const FEW: u64 = 4;

/// A table of fewer rows for each expression has its groups worked out as before: that is one small query, and this is two for each.
const LEAST: u64 = if cfg!(test) { 0 } else { 500_000 };

/// Is a view that counts `sets` expressions of a table of `rows` rows better kept from the `moved` ones that came and went than its
/// groups worked out? (Never from more than a run of first rows takes in at once: their pairs are held.)
pub(crate) fn pays(moved: u64, rows: u64, sets: usize) -> bool {
    let sets = sets as u64;
    rows >= LEAST * sets && moved <= crate::rerun::STEP_ROWS && moved.saturating_mul(FEW * sets) <= rows
}

/// What a view that counts distinct values is kept from.
pub(crate) struct Counted {
    /// Its columns that are its groups, in its GROUP BY's order.
    pub(crate) by: Vec<String>,
    /// How each of its others adds up (`TableMeta::merge`).
    merge: BTreeMap<String, String>,
    null_sums: bool,
    /// Its query, each count of distinct values 0.
    pub(crate) rest: LogicalPlan,
    pub(crate) sets: Vec<Distinct>,
}

/// An expression whose distinct values a view counts, all of them or those of a FILTER's rows, or both.
pub(crate) struct Distinct {
    /// Each group and value, `__k0`, …, and how many rows each FILTER lets through, `__n0`, …
    pub(crate) pairs: LogicalPlan,
    /// The view's columns that count them, each by its `__n`.
    columns: Vec<(String, usize)>,
}

impl Counted {
    /// Of a view's query, unoptimized: a GROUP BY of one table's rows, whose every column is a group or one count, sum, least or
    /// greatest, one at least a count of distinct values. None for any other.
    pub(crate) fn of(plan: &LogicalPlan) -> Option<Counted> {
        let LogicalPlan::Projection(shown) = plan else { return None };
        let LogicalPlan::Aggregate(agg) = shown.input.as_ref() else { return None };
        // (rows as they are: what a window or a GROUP BY under it makes of a row goes by the others beside it. And a row that went
        // doesn't bring the version it had, so what counts by it is worked out)
        if !crate::views::alone(&agg.input, false) || !crate::views::alone(plan, true) || agg.aggr_expr.iter().any(|e| crate::rerun::by_its_commit(&agg.input, e)) {
            return None;
        }
        // (a value is looked for by its bytes: none that has several for one, `row_keys::tells_apart`)
        let apart = |e: &Expr| crate::sql_order::field(e, agg.input.schema()).is_some_and(|f| crate::row_keys::tells_apart(&f));
        if !agg.group_expr.iter().all(|e| !matches!(e, Expr::GroupingSet(_)) && apart(e)) {
            return None;
        }
        let by = crate::rerun::selected(plan, agg)?;
        let (mut sets, mut rest): (Vec<(Expr, Vec<Option<Expr>>)>, Vec<Expr>) = (vec![], vec![]);
        let mut counts = BTreeMap::new(); // (an aggregate's place: its set's, and its FILTER's there)
        for (i, e) in agg.aggr_expr.iter().enumerate() {
            let Expr::AggregateFunction(a) = e.clone().unalias() else { return None };
            if !a.params.distinct {
                rest.push(e.clone());
                continue;
            }
            let [x] = &a.params.args[..] else { return None };
            let x = x.clone().unalias();
            if a.func.name() != "count" || !a.params.order_by.is_empty() || !apart(&x) || agg.group_expr.iter().any(|g| g.clone().unalias() == x) {
                return None;
            }
            let set = sets.iter().position(|(y, _)| *y == x).unwrap_or_else(|| { sets.push((x, vec![])); sets.len() - 1 });
            let only = a.params.filter.map(|f| *f);
            let filters = &mut sets[set].1;
            let n = filters.iter().position(|f| *f == only).unwrap_or_else(|| { filters.push(only); filters.len() - 1 });
            counts.insert(i + agg.group_expr.len(), (set, n));
            rest.push(count(lit(ScalarValue::Null)).alias(e.schema_name().to_string())); // (0: what came adds nothing to it here)
        }
        if sets.is_empty() {
            return None;
        }
        let zeroed = Aggregate::try_new(agg.input.clone(), agg.group_expr.clone(), rest).ok()?;
        let rest = plan.with_new_exprs(shown.expr.clone(), vec![LogicalPlan::Aggregate(zeroed)]).ok()?;
        let (key, merge) = crate::views::merges(&rest, None).ok()?;
        let adds_up = |column: &str, how: &str| rest.schema().field_with_unqualified_name(column).is_ok_and(|f| match how {
            "count" => true,
            "sum" => !f.data_type().is_floating(), // (a sum of DOUBLEs added in two parts is rounded twice)
            "min" | "max" => f.data_type().is_floating() || !crate::sql_order::keyed(f),
            _ => false,
        });
        if key.len() != by.len() || !merge.iter().all(|(c, how)| adds_up(c, how)) {
            return None;
        }
        let columns = |set: usize| shown.expr.iter().zip(plan.schema().fields()).filter_map(|(e, f)| {
            let Expr::Column(c) = e.clone().unalias_nested().data else { return None };
            counts.get(&agg.schema.index_of_column(&c).ok()?).filter(|(s, _)| *s == set).map(|(_, n)| (f.name().clone(), *n))
        }).collect();
        let sets = sets.iter().enumerate().map(|(i, (x, filters))| Ok(Distinct { pairs: pairs(agg, x, filters)?, columns: columns(i) })).collect::<Result<_>>().ok()?;
        Some(Counted { by, merge, null_sums: crate::views::null_sums(&rest), rest, sets })
    }

    /// The view's table `view` as one that keeps partial rows, which these are.
    pub(crate) fn partial(&self, view: &TableMeta) -> TableMeta {
        let mut partial = view.clone();
        (partial.key, partial.merge, partial.null_sums) = (self.by.clone(), self.merge.clone(), self.null_sums);
        partial
    }

    /// The groups' answers: the view's rows `kept` of them, and what `came` to each (`rest`'s answers of the rows that came, those of
    /// the rows that went taken back, and `Distinct::news`).
    pub(crate) async fn added_up(&self, lake: &Lake, view: &TableMeta, kept: &[RecordBatch], came: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
        let schema = view.schema()?;
        let rows = kept.iter().chain(came).map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
        let ctx = lake.session();
        ctx.register_table("__raw", Arc::new(MemTable::try_new(schema, vec![rows])?))?;
        Ok(ctx.sql(&crate::query::latest_sql(&self.partial(view), "__raw", false, false)).await?.collect().await?)
    }
}

impl Distinct {
    /// What came to the counts of each group of `by`: of the pairs with a row that `came` or `went`, those the table has now and had
    /// not, less those it had and has no more, `now` being how many rows it has of each.
    pub(crate) async fn news(&self, lake: &Lake, by: &[String], came: Vec<RecordBatch>, went: Vec<RecordBatch>, now: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
        let Some(schema) = came.iter().chain(&went).map(|b| b.schema()).next() else { return Ok(vec![]) };
        let ctx = lake.session();
        for (name, rows) in [("came", came), ("went", went), ("now", now)] {
            let rows = rows.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
            ctx.register_table(name, Arc::new(MemTable::try_new(schema.clone(), vec![rows])?))?;
        }
        let q = crate::text::quoted;
        let list = |n: usize, one: &dyn Fn(usize) -> String, by: &str| (0..n).map(one).collect::<Vec<_>>().join(by);
        let (keys, counts) = (by.len() + 1, schema.fields().len() - by.len() - 1);
        let all = |sign: &str, of: &str| format!("SELECT {}, {} FROM {of}", list(keys, &|i| format!("__k{i}"), ", "), list(counts, &|n| format!("{sign}__n{n} AS __n{n}"), ", "));
        let moved = format!("{} UNION ALL {}", all("", "came"), all("-", "went"));
        let moved = format!("SELECT {k}, {} FROM ({moved}) GROUP BY {k}", list(counts, &|n| format!("sum(__n{n}) AS __n{n}"), ", "), k = list(keys, &|i| format!("__k{i}"), ", "));
        let on = list(keys, &|i| format!("(m.__k{i} IS NOT DISTINCT FROM t.__k{i})"), " AND ");
        let groups = by.iter().enumerate().map(|(i, name)| format!("m.__k{i} AS {}", q(name)));
        let has = |n: &usize| format!("coalesce(t.__n{n}, 0)");
        let new = |n: &usize| format!("sum(CASE WHEN {h} > 0 THEN 1 ELSE 0 END - CASE WHEN {h} - m.__n{n} > 0 THEN 1 ELSE 0 END)", h = has(n));
        let news = self.columns.iter().map(|(name, n)| format!("{} AS {}", new(n), q(name)));
        let sql = format!("SELECT {} FROM ({moved}) m LEFT JOIN now t ON {on} GROUP BY {}", groups.chain(news).collect::<Vec<_>>().join(", "), list(by.len(), &|i| format!("m.__k{i}"), ", "));
        Ok(ctx.sql(&sql).await?.collect().await?)
    }
}

/// The groups and values of `agg`'s rows that one of `filters` lets through, and how many rows of each every one does.
fn pairs(agg: &Aggregate, x: &Expr, filters: &[Option<Expr>]) -> Result<LogicalPlan> {
    let any = filters.iter().cloned().collect::<Option<Vec<_>>>().and_then(|all| all.into_iter().reduce(Expr::or));
    // (a value that may fail is worked out where a FILTER keeps the row, as a count's own is, `checked`)
    let x = &match &any {
        Some(any) if !matches!(x, Expr::Column(_)) => when(any.clone(), x.clone()).end()?,
        _ => x.clone(),
    };
    let asked = any.into_iter().fold(x.clone().is_not_null(), Expr::and);
    let rows = |(n, only): (usize, &Option<Expr>)| -> Result<Expr> {
        let all = count(lit(1i64));
        Ok(match only { Some(f) => all.filter(f.clone()).build()?, None => all }.alias(format!("__n{n}")))
    };
    let counts = filters.iter().enumerate().map(rows).collect::<Result<Vec<_>>>()?;
    let keys = agg.group_expr.len() + 1;
    let grouped = LogicalPlanBuilder::from(agg.input.as_ref().clone()).filter(asked)?.aggregate(agg.group_expr.iter().chain([x]).cloned(), counts)?.build()?;
    let names = (0..grouped.schema().fields().len()).map(|i| {
        let column = Expr::Column(Column::from(grouped.schema().qualified_field(i)));
        if i < keys { column.alias(format!("__k{i}")) } else { column }
    }).collect::<Vec<_>>();
    Ok(LogicalPlanBuilder::from(grouped).project(names)?.build()?)
}
