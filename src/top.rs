//! A view of each key's first rows, or of the first rows of all, kept from the change (G1's top rule; T1).
//!
//! `… WHERE r <= n` over `row_number()`, `rank()` or `dense_rank() OVER (PARTITION BY k ORDER BY o) AS r` (each
//! bidder's last bid on each auction, each auction's top ten bids), and `ORDER BY o LIMIT n` (the ten biggest
//! bids), over one table's rows read row by row, or those of several joined (ADR-164). After rows were only added,
//! a key's first n are the first n of its kept rows and the added ones: a row past a key's n-th stays past it as
//! rows come. So a run reads the rows the change added (the view's query over them alone: their own first n of each
//! key) and the view's rows of the keys those touch, never the table. A delete or an update can take a kept row out,
//! and the row that then moves up is in the table alone: such a change works its keys out again from the table
//! (`rerun.rs`). Through joins the same holds of the rows one table gained, while the others stay as they were, where
//! its rows only add to the joined ones (`grows_by`): each new order meets its product, and no order kept is another.
//!
//! The rule holds for ties too: `rank()` counts the rows ahead of a row, all of them kept when it is within n,
//! and `dense_rank()` the values ahead of it, each held by a kept row; `row_number()` and `LIMIT` break a tie
//! either way, as a run over the table does.
use anyhow::{ensure, Result};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, lexsort_to_indices, take_record_batch, SortColumn, SortOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ScalarValue, TableReference};
use datafusion::logical_expr::{Expr, LogicalPlan, Operator};
use datafusion::sql::sqlparser::ast;
use std::collections::HashSet;

/// What a view of first rows keeps, by its columns.
#[derive(Clone, Debug, PartialEq)]
pub struct Top {
    /// The key whose first rows it keeps (none: the first rows of all, `ORDER BY … LIMIT`).
    pub by: Vec<String>,
    /// The order that says which come first, and how each column sorts.
    pub order: Vec<(String, SortOptions)>,
    pub n: usize,
    pub rank: Rank,
    /// The column that shows each row's rank, if the view selects it.
    pub ranked: Option<String>,
    /// Newest first by the commit that changed each row (`rerun::CHANGED`, a view of each key's newest row with no
    /// `sequence_by`: M10a), its place among the rows the window reads, then by the row's id (`rerun::PLACED`; none in a view
    /// stored before it was kept: by the row's place in the change); the view keeps neither, and needs none: a row the
    /// change added is newer than every kept one. One row of each key.
    pub commit: Option<(usize, Option<usize>)>,
}

/// How rows are counted toward n: one at a time (`row_number()`, `LIMIT`), or tied rows alike (`rank()`, counting the rows
/// ahead; `dense_rank()`, the values ahead).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Rank {
    Row,
    Rank,
    Dense,
}

impl Top {
    /// The first rows `plan` (a view's query, unoptimized) keeps, when it is a view of them over rows that some table's new ones
    /// only add to (`grows`), and each column its key and order read is one it selects as it is (so its own rows say which key
    /// and place each is). None for any other query.
    pub fn of(plan: &LogicalPlan) -> Option<Top> {
        let top = peeled(plan);
        limited(top).or_else(|| ranked(top)).filter(|t| t.n > 0 && (!t.order.is_empty() || t.commit.is_some()))
    }

    /// The rows a first-rows window reads (the view's query under it) and, for each of the view's columns, the column of
    /// those rows it shows (None: the rank): its rows are counted here (`rows`), not by the window, which sorts the rows
    /// whole. None for `ORDER BY … LIMIT`, whose query keeps its first rows as it reads them.
    pub fn beneath(plan: &LogicalPlan) -> Option<(LogicalPlan, Vec<Option<usize>>)> {
        let top = peeled(plan);
        let (_, w, win) = windowed(top)?;
        let width = win.input.schema().fields().len();
        let shown = (0..top.schema().fields().len()).map(|j| down(top, w, j).map(|i| (i < width).then_some(i)));
        Some((win.input.as_ref().clone(), shown.collect::<Option<_>>()?))
    }

    /// Whether what `rows` gives has each key once: its one first row, no other tied with it.
    pub fn one_a_key(&self) -> bool { self.commit.is_some() || self.n == 1 && self.rank == Rank::Row }

    /// Each key's first n of `input` (rows `beneath` gives), as the view's columns `schema` (its query's) shows them.
    pub fn rows(&self, schema: &SchemaRef, input: &[RecordBatch], shown: &[Option<usize>]) -> Result<RecordBatch> {
        let newest;
        let input = match (self.commit, input.first()) {
            (Some((commit, id)), Some(b)) => {
                // (newest first: by the commit that changed each row, then the later of one commit's)
                let all = concat_batches(&b.schema(), input)?;
                let at: ArrayRef = std::sync::Arc::new(UInt32Array::from_iter_values(0..all.num_rows() as u32));
                let later = id.map_or(at, |i| all.column(i).clone());
                let down = Some(SortOptions { descending: true, nulls_first: false });
                let order = lexsort_to_indices(&[SortColumn { values: all.column(commit).clone(), options: down }, SortColumn { values: later, options: down }], None)?;
                newest = [take_record_batch(&all, &order)?];
                &newest[..]
            }
            _ => input,
        };
        let n: usize = input.iter().map(|b| b.num_rows()).sum();
        let columns = shown.iter().zip(schema.fields()).map(|(at, f)| match at {
            Some(i) => {
                let parts = input.iter().map(|b| b.column(*i).clone()).collect::<Vec<_>>();
                let c = match parts.is_empty() {
                    true => datafusion::arrow::array::new_empty_array(f.data_type()),
                    false => datafusion::arrow::compute::concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?,
                };
                Ok(crate::query::strict(&c, f.data_type())?)
            }
            None => crate::query::strict(&(std::sync::Arc::new(UInt64Array::from(vec![0; n])) as ArrayRef), f.data_type()), // (the rank: counted below)
        });
        let rows = RecordBatch::try_new_with_options(schema.clone(), columns.collect::<Result<Vec<_>>>()?, &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n)))?;
        self.first(schema, &rows)
    }

    /// Each key's first n rows of `kept` (the view's rows of the keys the change touched, any system columns after its
    /// own) and `added` (each key's first of the rows the change added alone), as `schema` (the view's table) holds
    /// them: the rows of keys `kept` has none of (new keys, whose rows of `added` are their first already), and the
    /// first of the others.
    pub fn kept(&self, schema: &SchemaRef, kept: &[RecordBatch], added: &[RecordBatch]) -> Result<(RecordBatch, RecordBatch)> {
        let fit = |bs: &[RecordBatch]| -> Result<RecordBatch> { Ok(concat_batches(schema, &bs.iter().map(|b| crate::query::conform(b, schema)).collect::<Result<Vec<_>>>()?)?) };
        let (kept, added) = (fit(kept)?, fit(added)?);
        if kept.num_rows() == 0 && !self.by.is_empty() {
            return Ok((added, RecordBatch::new_empty(schema.clone())));
        }
        let (fresh, mixed) = match self.by.is_empty() {
            true => (None, added),
            false => {
                let keys = RowConverter::new(self.by.iter().map(|c| Ok(SortField::new(schema.field_with_name(c)?.data_type().clone()))).collect::<Result<Vec<_>>>()?)?;
                // (one key as the view's query makes them, -0.0 as 0.0, a jsonb's zeros cut: `sql_order::one_spelling` by the column's field)
                let at = |b: &RecordBatch| -> Result<Rows> { Ok(keys.convert_columns(&self.by.iter().map(|c| Ok(spelled(schema, b, c)?)).collect::<Result<Vec<ArrayRef>>>()?)?) };
                let (k, a) = (at(&kept)?, at(&added)?);
                let held: HashSet<&[u8]> = (0..kept.num_rows()).map(|i| k.row(i).data()).collect();
                let old: BooleanArray = (0..added.num_rows()).map(|i| Some(held.contains(a.row(i).data()))).collect();
                let new = datafusion::arrow::compute::not(&old)?;
                (Some(filter_record_batch(&added, &new)?), filter_record_batch(&added, &old)?)
            }
        };
        let first = match self.commit {
            Some(_) => mixed, // (each key's newest of the change, newer than the row kept)
            None => self.first(schema, &concat_batches(schema, [&kept, &mixed])?)?,
        };
        Ok((fresh.unwrap_or_else(|| RecordBatch::new_empty(schema.clone())), first))
    }

    /// Each key's first n rows of `rows`, their rank column (if shown) counted again. Newest first by commit: each key's
    /// first row as `rows` has them (`rows` put them newest first).
    fn first(&self, schema: &SchemaRef, rows: &RecordBatch) -> Result<RecordBatch> {
        // (the order columns by their keys, as the query sorts them (`sql_order::order_key`: 9 before 18 in a jsonb, 36 hours after
        // a day), and a key's as `=` has them, a jsonb's zeros cut (`spelled`): the rows taken keep their own values)
        let col = |c: &str| -> Result<ArrayRef> {
            let i = schema.index_of(c)?;
            Ok(crate::sql_order::order_key(schema.field(i), rows.column(i))?)
        };
        if self.commit.is_some() {
            let keys = RowConverter::new(self.by.iter().map(|c| Ok(SortField::new(schema.field_with_name(c)?.data_type().clone()))).collect::<Result<Vec<_>>>()?)?;
            let k = keys.convert_columns(&self.by.iter().map(|c| spelled(schema, rows, c)).collect::<Result<Vec<_>>>()?)?;
            let mut seen = HashSet::new();
            let keep: Vec<u32> = (0..rows.num_rows()).filter(|&i| seen.insert(k.row(i).data().to_vec())).map(|i| i as u32).collect();
            return Ok(take_record_batch(rows, &UInt32Array::from(keep))?);
        }
        let mut sort: Vec<SortColumn> = self.by.iter().map(|c| Ok(SortColumn { values: spelled(schema, rows, c)?, options: None })).collect::<Result<_>>()?;
        sort.extend(self.order.iter().map(|(c, o)| Ok(SortColumn { values: col(c)?, options: Some(*o) })).collect::<Result<Vec<_>>>()?);
        let sorted = lexsort_to_indices(&sort, None)?;
        // (the key and order columns in that order; the rows themselves are taken once, the kept ones only)
        let converted = |cols: &[SortColumn]| -> Result<Rows> {
            let cols = cols.iter().map(|c| Ok(datafusion::arrow::compute::take(c.values.as_ref(), &sorted, None)?)).collect::<Result<Vec<ArrayRef>>>()?;
            let c = RowConverter::new(cols.iter().map(|a| SortField::new(a.data_type().clone())).collect())?;
            Ok(c.convert_columns(&cols)?)
        };
        let (by, order) = sort.split_at(self.by.len());
        let (keys, places) = (converted(by)?, converted(order)?);
        let (mut keep, mut ranks) = (vec![], vec![]);
        let (mut seen, mut rank, mut dense) = (0u64, 0u64, 0u64);
        for i in 0..sorted.len() {
            let same_key = i > 0 && (self.by.is_empty() || keys.row(i) == keys.row(i - 1));
            let tied = same_key && places.row(i) == places.row(i - 1);
            seen = if same_key { seen + 1 } else { 1 };
            if !tied {
                rank = seen;
                dense = if same_key { dense + 1 } else { 1 };
            }
            let r = match self.rank {
                Rank::Row => seen,
                Rank::Rank => rank,
                Rank::Dense => dense,
            };
            if r <= self.n as u64 {
                keep.push(sorted.value(i));
                ranks.push(r);
            }
        }
        let mut out = take_record_batch(rows, &UInt32Array::from(keep))?;
        if let Some(c) = &self.ranked {
            let i = schema.index_of(c)?;
            let mut columns = out.columns().to_vec();
            columns[i] = crate::query::strict(&(std::sync::Arc::new(UInt64Array::from(ranks)) as ArrayRef), schema.field(i).data_type())?;
            out = RecordBatch::try_new(schema.clone(), columns)?;
        }
        ensure!(out.num_columns() == schema.fields().len(), "first rows of {} columns for a view of {}", out.num_columns(), schema.fields().len());
        Ok(out)
    }

    /// How these are kept from the change, as `pondra.flows` says it.
    pub fn said(&self) -> String {
        let rows = match self.n {
            1 => "row is".to_string(),
            n => format!("{n} rows are"),
        };
        if self.commit.is_some() {
            return "each key's newest row is kept from the change (an added row takes its key's place)".into();
        }
        let (of, ord) = match self.by.is_empty() {
            true => (String::from("the first"), "the"),
            false => (String::from("each key's first"), "its key's"),
        };
        let nth = match (self.n % 10, self.n % 100) {
            _ if self.n == 1 => "first".to_string(),
            (1, r) if r != 11 => format!("{}st", self.n),
            (2, r) if r != 12 => format!("{}nd", self.n),
            (3, r) if r != 13 => format!("{}rd", self.n),
            _ => format!("{}th", self.n),
        };
        format!("{of} {rows} kept from the change (an added row goes in only ahead of {ord} {nth})")
    }
}

/// Column `c` of `b` (whose columns are `schema`'s), each value in the one spelling its `=` shares, by the column's field
/// (`sql_order::one_spelling`): a key's jsonb compares by value.
fn spelled(schema: &SchemaRef, b: &RecordBatch, c: &str) -> Result<ArrayRef> {
    let i = schema.index_of(c)?;
    Ok(crate::sql_order::one_spelling(schema.field(i), b.column(i))?)
}

/// The `SELECT DISTINCT ON (k) … ORDER BY k, o` that `q` is, or that it reads through SELECTs of columns alone, whose rows' order says nothing.
pub(crate) fn distinct_on(q: &mut ast::Query) -> Option<&mut ast::Query> {
    if q.limit_clause.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return None; // (cut by its order: that stays with it)
    }
    let ast::SetExpr::Select(s) = q.body.as_ref() else { return None };
    if let Some(ast::Distinct::On(_)) = s.distinct {
        return Some(q);
    }
    let column = |i: &ast::SelectItem| match i {
        ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => matches!(e, ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)),
        ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => true,
        _ => false,
    };
    let grouped = !matches!(&s.group_by, ast::GroupByExpr::Expressions(by, more) if by.is_empty() && more.is_empty()) || s.having.is_some() || s.qualify.is_some();
    if s.distinct.is_some() || grouped || !s.projection.iter().all(column) {
        return None;
    }
    let ast::SetExpr::Select(s) = q.body.as_mut() else { return None };
    match &mut s.from[..] {
        [ast::TableWithJoins { relation: ast::TableFactor::Derived { lateral: false, subquery, sample: None, .. }, joins }] if joins.is_empty() => distinct_on(subquery),
        _ => None,
    }
}

/// `q`, a `SELECT DISTINCT ON (k) … ORDER BY k, o` (`distinct_on`), as the window it means: each k's first row by o,
/// `… QUALIFY row_number() OVER (PARTITION BY k ORDER BY o) = 1`. That a run keeps from the change where it can, and works out at the
/// changed keys where it can't; a DISTINCT ON's rows were worked out whole at each run. None where its keys aren't read here; a key read
/// as another than the planner's is told by `same_first`.
pub(crate) fn placed(q: &ast::Query) -> Option<ast::Query> {
    let mut q = q.clone();
    let by = match q.order_by.take().map(|o| o.kind) {
        Some(ast::OrderByKind::Expressions(by)) => by,
        Some(_) => return None,
        None => vec![],
    };
    let ast::SetExpr::Select(s) = q.body.as_mut() else { return None };
    let Some(ast::Distinct::On(on)) = s.distinct.take() else { return None };
    if s.qualify.is_some() {
        return None; // (it takes its rows before the DISTINCT ON does)
    }
    // (an item's place, or its new name, stands for the item)
    let meant = |e: &ast::Expr| {
        let item = |i: &ast::SelectItem| match i {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => Some(e.clone()),
            _ => None,
        };
        match (crate::meant::place(e), e) {
            (Some(at), _) => s.projection.get(at).and_then(item),
            (None, ast::Expr::Identifier(n)) => {
                let named = |i: &&ast::SelectItem| matches!(i, ast::SelectItem::ExprWithAlias { alias, .. } if crate::text::ident(alias) == crate::text::ident(n));
                Some(s.projection.iter().find(named).and_then(item).unwrap_or_else(|| e.clone()))
            }
            _ => Some(e.clone()),
        }
    };
    let keys = on.iter().map(|e| Some(crate::text::print(&meant(e)?))).collect::<Option<Vec<_>>>()?;
    let order = by.iter().skip(on.len()).map(|o| Some(crate::text::print(&ast::OrderByExpr { expr: meant(&o.expr)?, ..o.clone() }))).collect::<Option<Vec<_>>>()?;
    let order = if order.is_empty() { String::new() } else { format!(" ORDER BY {}", order.join(", ")) };
    s.qualify = Some(crate::expander::parse_expr(&format!("row_number() OVER (PARTITION BY {}{order}) = 1", keys.join(", "))).ok()?);
    Some(q)
}

/// Whether plan `placed` gives each key's first row as plan `on` does, a DISTINCT ON: the same rows, columns, keys and order.
pub(crate) fn same_first(on: &LogicalPlan, placed: &LogicalPlan) -> bool {
    let LogicalPlan::Distinct(datafusion::logical_expr::Distinct::On(d)) = on else { return false };
    let LogicalPlan::Projection(p) = placed else { return false };
    let Some((f, _, win)) = windowed(placed) else { return false };
    let [e] = &win.window_expr[..] else { return false };
    let Expr::WindowFunction(w) = e.clone().unalias_nested().data else { return false };
    let sorts = d.sort_expr.as_deref().unwrap_or_default();
    let keys = sorts.iter().zip(&d.on_expr).all(|(s, k)| s.expr == *k);
    let one = bound(&f.predicate).is_some_and(|(c, n)| n == 1 && Some(&c.name) == win.schema.fields().last().map(|f| f.name()));
    keys && one && d.input == win.input && d.select_expr == p.expr && w.params.partition_by == d.on_expr && w.params.order_by[..] == sorts[sorts.len().min(d.on_expr.len())..]
}

/// The n of an `ORDER BY … LIMIT n` (no OFFSET) under `top`'s projections and aliases, the node that gives those rows, and its sort.
fn cut(top: &LogicalPlan) -> Option<(usize, &LogicalPlan, &datafusion::logical_expr::Sort)> {
    use datafusion::logical_expr::{FetchType, SkipType};
    match under(top)? {
        LogicalPlan::Limit(l) => {
            let (SkipType::Literal(0), FetchType::Literal(Some(n)), LogicalPlan::Sort(s)) = (l.get_skip_type().ok()?, l.get_fetch_type().ok()?, l.input.as_ref()) else { return None };
            Some((n.min(s.fetch.unwrap_or(n)), l.input.as_ref(), s))
        }
        p @ LogicalPlan::Sort(s) => Some((s.fetch?, p, s)),
        _ => None,
    }
}

/// `ORDER BY … LIMIT n` (no OFFSET) under the view's projections and aliases, over rows read row by row.
fn limited(top: &LogicalPlan) -> Option<Top> {
    let (n, node, sort) = cut(top)?;
    grows(&sort.input, None).then_some(())?;
    let order = sort.expr.iter().map(|s| match &s.expr {
        Expr::Column(c) => Some((shown(top, node, sort.input.schema().index_of_column(c).ok()?)?, SortOptions { descending: !s.asc, nulls_first: s.nulls_first })),
        _ => None,
    });
    Some(Top { by: vec![], order: order.collect::<Option<_>>()?, n, rank: Rank::Row, ranked: None, commit: None })
}

/// A filter that bounds a ranking window's rank, under the view's projections and aliases, the window over rows read row
/// by row.
fn ranked(top: &LogicalPlan) -> Option<Top> {
    let (f, w, win) = windowed(top)?;
    let (col, n) = bound(&f.predicate)?;
    let [e] = &win.window_expr[..] else { return None };
    let Expr::WindowFunction(wf) = e.clone().unalias_nested().data else { return None };
    let rank = match wf.fun.name() {
        "row_number" => Rank::Row,
        "rank" => Rank::Rank,
        "dense_rank" => Rank::Dense,
        _ => return None,
    };
    let width = win.input.schema().fields().len();
    (wf.params.filter.is_none() && down(&f.input, w, f.input.schema().index_of_column(&col).ok()?) == Some(width)).then_some(())?;
    grows(&win.input, None).then_some(())?;
    // (each column the view shows carried as it is from the window's rows: none worked out from the rank, which moves)
    (0..top.schema().fields().len()).all(|j| down(top, w, j).is_some()).then_some(())?;
    let column = |e: &Expr| match e {
        Expr::Column(c) => shown(top, w, win.input.schema().index_of_column(c).ok()?),
        _ => None,
    };
    let by = wf.params.partition_by.iter().map(column).collect::<Option<Vec<_>>>()?;
    // (newest first by the commit that changed each row: one of each key, the column not kept)
    let hidden = |s: &datafusion::logical_expr::SortExpr, own: fn(&str) -> bool| match &s.expr {
        Expr::Column(c) if own(&c.name) && !s.asc && column(&s.expr).is_none() => win.input.schema().index_of_column(c).ok(),
        _ => None,
    };
    // (over one table: the commits of two say nothing of which of their joined rows came last)
    if let (Some(()), true, [s, id @ ..]) = (alone(&win.input), n == 1 && rank == Rank::Row && !by.is_empty(), &wf.params.order_by[..]) {
        if let (Some(at), [] | [_]) = (hidden(s, |c| c == crate::rerun::CHANGED), id) {
            let id = id.first().map(|s| hidden(s, |c| c.starts_with(crate::rerun::PLACED)));
            if id != Some(None) {
                return Some(Top { by, order: vec![], n, rank, ranked: shown(top, w, width), commit: Some((at, id.flatten())) });
            }
        }
    }
    let order = wf.params.order_by.iter().map(|s| Some((column(&s.expr)?, SortOptions { descending: !s.asc, nulls_first: s.nulls_first })));
    Some(Top { by, order: order.collect::<Option<_>>()?, n, rank, ranked: shown(top, w, width), commit: None })
}

/// `plan` under the ORDER BYs with no LIMIT at its top: its rows are a set.
pub(crate) fn peeled(mut plan: &LogicalPlan) -> &LogicalPlan {
    while let LogicalPlan::Sort(s) = plan {
        match s.fetch {
            None => plan = &s.input,
            Some(_) => break,
        }
    }
    plan
}

/// The filter under the view's projections and aliases, the node under its own, and that node as a window.
fn windowed(top: &LogicalPlan) -> Option<(&datafusion::logical_expr::Filter, &LogicalPlan, &datafusion::logical_expr::Window)> {
    let LogicalPlan::Filter(f) = under(top)? else { return None };
    let w = under(&f.input)?;
    let LogicalPlan::Window(win) = w else { return None };
    Some((f, w, win))
}

/// The node under `p`'s projections and aliases, when none of them reads other rows or answers otherwise as time passes.
pub(crate) fn under(mut p: &LogicalPlan) -> Option<&LogicalPlan> {
    while let LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) = p {
        if p.expressions().iter().any(other) {
            return None;
        }
        p = p.inputs()[0];
    }
    Some(p)
}

/// Whether an expression reads other rows than its own (a subquery, an outer reference, a window or an aggregate), or
/// may answer otherwise with nothing else changing (`now()`, `random()`).
pub(crate) fn other(e: &Expr) -> bool {
    crate::optimize::any_in(e, &mut |e| matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::OuterReferenceColumn(..) | Expr::WindowFunction(_) | Expr::AggregateFunction(_))
        || matches!(e, Expr::ScalarFunction(f) if f.func.signature().volatility != datafusion::logical_expr::Volatility::Immutable))
}

/// `column <= n` (or `< n + 1`, `= 1`, either way round): the column and n.
fn bound(e: &Expr) -> Option<(datafusion::common::Column, usize)> {
    let Expr::BinaryExpr(b) = e else { return None };
    let whole = |e: &Expr| match e {
        Expr::Literal(v, _) => match v.cast_to(&datafusion::arrow::datatypes::DataType::Int64).ok()? {
            ScalarValue::Int64(Some(n)) if n > 0 => Some(n as usize),
            _ => None,
        },
        _ => None,
    };
    let (c, op, n) = match (&*b.left, &*b.right) {
        (Expr::Column(c), r) => (c, b.op, whole(r)?),
        (l, Expr::Column(c)) => (c, b.op.swap()?, whole(l)?),
        _ => return None,
    };
    let n = match op {
        Operator::LtEq => n,
        Operator::Lt => n.checked_sub(1)?,
        Operator::Eq if n == 1 => 1,
        _ => return None,
    };
    Some((c.clone(), n))
}

/// Rows read row by row from one table: projections, filters and aliases over its scan, nothing that reads other rows or
/// answers otherwise as time passes.
fn alone(p: &LogicalPlan) -> Option<()> {
    if p.expressions().iter().any(other) {
        return None;
    }
    match p {
        LogicalPlan::TableScan(_) => Some(()),
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => alone(p.inputs()[0]),
        _ => None,
    }
}

/// Do new rows of table `of` (None: of some table) only add rows to what `p` gives, those it gave staying as they were? It is read row by
/// row, or on a side of a join that keeps every row it is given: either of an inner one, the left of a LEFT JOIN (not the right: a match
/// takes the place of a row padded with NULLs). Not of an as-of join: a later quote takes an earlier one's place.
pub(crate) fn grows(p: &LogicalPlan, of: Option<&TableReference>) -> bool {
    use datafusion::common::JoinType::*;
    if of.is_some_and(|of| crate::rerun::lowest(p, of)) {
        return true;
    }
    if p.expressions().iter().any(other) {
        return false;
    }
    match p {
        LogicalPlan::TableScan(_) => of.is_none(),
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => grows(p.inputs()[0], of),
        LogicalPlan::Join(j) if !crate::asof::marked(j) => {
            matches!(j.join_type, Inner | Left | LeftSemi | LeftAnti | LeftMark) && grows(&j.left, of) || matches!(j.join_type, Inner | Right | RightSemi | RightAnti | RightMark) && grows(&j.right, of)
        }
        _ => false,
    }
}

/// Whether new rows of table `of` only add rows to those that `plan`'s first rows, or its windows, read (`Adds::of`), each by itself: it
/// reads the table once, where its rows only add (`grows`). (Read twice, a new row meets the table's others.)
pub fn grows_by(plan: &LogicalPlan, of: &TableReference) -> bool {
    let mut reads = 0;
    let _ = crate::optimize::steps_seen(plan, &mut |p| {
        reads += usize::from(crate::rerun::lowest(p, of));
        Ok(TreeNodeRecursion::Continue)
    });
    let top = peeled(plan);
    let from = cut(top).map(|(_, _, s)| s.input.as_ref()).or_else(|| windowed(top).map(|(_, _, w)| w.input.as_ref())).or_else(|| crate::goes_on::beneath(top));
    reads == 1 && from.is_some_and(|p| grows(p, Some(of)))
}

/// The tables of `plan`, a view that adds to its rows (`Adds::of`) over several, whose added rows its runs keep them from (`grows_by`): None over one table.
pub fn grown(plan: &LogicalPlan) -> Option<Vec<String>> {
    let mut read: Vec<TableReference> = vec![];
    let _ = crate::optimize::steps_seen(plan, &mut |p| {
        if let LogicalPlan::TableScan(t) = p {
            read.extend((!read.contains(&t.table_name)).then(|| t.table_name.clone()));
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (read.len() > 1).then(|| read.iter().filter(|t| grows_by(plan, t)).map(|t| t.table().to_string()).collect())
}

/// The view's column that column `i` of `node` (a node under the view's top) is, carried as it is.
pub(crate) fn shown(top: &LogicalPlan, node: &LogicalPlan, i: usize) -> Option<String> {
    (0..top.schema().fields().len()).find(|&j| down(top, node, j) == Some(i)).map(|j| top.schema().field(j).name().clone())
}

/// Where column `i` of `p` comes from in `node`'s columns, carried as it is by the projections, filters, aliases, sorts
/// and limits between them; None if it is worked out on the way.
fn down(p: &LogicalPlan, node: &LogicalPlan, i: usize) -> Option<usize> {
    if std::ptr::eq(p, node) {
        return Some(i);
    }
    match p {
        LogicalPlan::Projection(pr) => match pr.expr.get(i)?.clone().unalias_nested().data {
            Expr::Column(c) => down(&pr.input, node, pr.input.schema().index_of_column(&c).ok()?),
            _ => None,
        },
        LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) => down(p.inputs()[0], node, i),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// `sql`'s plan as a view's is planned, over `bid` (auction, bidder, price, at), empty.
    async fn planned(sql: &str) -> LogicalPlan {
        let ctx = SessionContext::new();
        let s = Arc::new(Schema::new(["auction", "bidder", "price", "at"].map(|c| Field::new(c, DataType::Int64, true)).to_vec()));
        ctx.register_table("bid", Arc::new(datafusion::datasource::MemTable::try_new(s.clone(), vec![vec![RecordBatch::new_empty(s)]]).unwrap())).unwrap();
        ctx.sql(sql).await.unwrap().into_unoptimized_plan()
    }

    fn desc() -> SortOptions { SortOptions { descending: true, nulls_first: true } }

    #[tokio::test]
    async fn each_keys_first_rows_by_a_rank_kept_under_a_bound() {
        let q18 = planned("SELECT auction, bidder, price, at FROM (SELECT *, row_number() OVER (PARTITION BY bidder, auction ORDER BY at DESC) AS r FROM bid) WHERE r <= 1").await;
        assert_eq!(Top::of(&q18), Some(Top { by: vec!["bidder".into(), "auction".into()], order: vec![("at".into(), desc())], n: 1, rank: Rank::Row, ranked: None, commit: None }));
        let q19 = planned("SELECT * FROM (SELECT auction, bidder, price, rank() OVER (PARTITION BY auction ORDER BY price DESC) AS place FROM bid) AS b WHERE place < 11 ORDER BY auction").await;
        assert_eq!(Top::of(&q19), Some(Top { by: vec!["auction".into()], order: vec![("price".into(), desc())], n: 10, rank: Rank::Rank, ranked: Some("place".into()), commit: None }));
        let dense = planned("SELECT auction, price, d FROM (SELECT *, dense_rank() OVER (PARTITION BY auction ORDER BY price) AS d FROM bid WHERE price > 5) WHERE 1 = d").await;
        assert_eq!(Top::of(&dense).map(|t| (t.n, t.rank, t.order[0].1.descending)), Some((1, Rank::Dense, false)));
    }

    /// A DISTINCT ON says what the window does: the same rows, keys and order by the planner's own reading, whatever its keys are called.
    #[tokio::test]
    async fn a_distinct_on_is_each_keys_first_row() {
        for (on, by) in [
            ("SELECT DISTINCT ON (auction) auction, bidder, price FROM bid ORDER BY auction, price DESC", Some(("auction", "price"))),
            ("SELECT DISTINCT ON (auction) * FROM bid WHERE price > 5 ORDER BY auction, price DESC NULLS LAST", Some(("auction", "price"))),
            ("SELECT DISTINCT ON (auction) auction AS a, price AS p FROM bid ORDER BY auction, p DESC", Some(("a", "p"))), // (its new name)
            ("SELECT a, p FROM (SELECT DISTINCT ON (auction) auction AS a, price AS p FROM bid ORDER BY auction, price) AS t ORDER BY a", Some(("a", "p"))),
            ("SELECT DISTINCT ON (auction) auction, price FROM bid ORDER BY auction, at", None), // (its order isn't shown: by key)
            ("SELECT DISTINCT ON (auction) auction, price FROM bid", None),                      // (any row of each)
            ("SELECT * FROM (SELECT DISTINCT ON (auction) auction, price FROM bid ORDER BY auction, price) AS t WHERE price > 5", None),
        ] {
            let mut q = crate::expander::parse_query(on).unwrap();
            let at = distinct_on(&mut q).unwrap_or_else(|| panic!("{on}"));
            let new = placed(at).unwrap_or_else(|| panic!("{on}"));
            let (was, now) = (planned(&crate::text::print(at)).await, planned(&crate::text::print(&new)).await);
            assert!(same_first(&was, &now), "{on}:\n{was}\n{now}");
            *at = new;
            let top = Top::of(&planned(&crate::text::print(&q)).await);
            assert_eq!(top.map(|t| (t.by[0].clone(), t.order[0].0.clone())), by.map(|(k, o)| (k.to_string(), o.to_string())), "{on}");
        }
        for sql in [
            "SELECT DISTINCT ON (auction) auction, price FROM bid ORDER BY auction, price LIMIT 3",
            "SELECT DISTINCT auction FROM bid",
            "SELECT count(*) FROM (SELECT DISTINCT ON (auction) auction, price FROM bid ORDER BY auction, price) AS t",
            "SELECT auction, sum(price) FROM (SELECT DISTINCT ON (auction) auction, price FROM bid ORDER BY auction, price) AS t GROUP BY auction",
        ] {
            assert!(distinct_on(&mut crate::expander::parse_query(sql).unwrap()).is_none(), "{sql}");
        }
        // (another key, another order, another column: not the same)
        let on = planned("SELECT DISTINCT ON (auction) auction, price FROM bid ORDER BY auction, price").await;
        for other in ["PARTITION BY bidder ORDER BY price", "PARTITION BY auction ORDER BY price DESC", "PARTITION BY auction ORDER BY price, at", "PARTITION BY auction"] {
            assert!(!same_first(&on, &planned(&format!("SELECT auction, price FROM bid QUALIFY row_number() OVER ({other}) = 1")).await), "{other}");
        }
        assert!(!same_first(&on, &planned("SELECT auction, at FROM bid QUALIFY row_number() OVER (PARTITION BY auction ORDER BY price) = 1").await));
    }

    #[tokio::test]
    async fn the_first_rows_of_all_under_order_by_and_limit() {
        let t = planned("SELECT auction, price FROM bid WHERE price > 5 ORDER BY price DESC, auction LIMIT 3").await;
        assert_eq!(Top::of(&t), Some(Top { by: vec![], order: vec![("price".into(), desc()), ("auction".into(), SortOptions { descending: false, nulls_first: false })], n: 3, rank: Rank::Row, ranked: None, commit: None }));
    }

    #[tokio::test]
    async fn what_isnt_first_rows_kept_from_the_change_is_none() {
        for sql in [
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY auction ORDER BY price) AS r FROM bid) WHERE r > 1", // (all but the first)
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY auction ORDER BY price) AS r FROM bid) WHERE r <= 2 AND price > 3", // (a kept row may be filtered out)
            "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY auction ORDER BY price) AS r, count(*) OVER (PARTITION BY auction) AS c FROM bid) WHERE r <= 2",
            "SELECT auction, r * 10 AS r10 FROM (SELECT *, row_number() OVER (PARTITION BY auction ORDER BY price) AS r FROM bid) WHERE r <= 2", // (worked out from the rank)
            "SELECT auction FROM (SELECT *, row_number() OVER (PARTITION BY auction ORDER BY price) AS r FROM bid) WHERE r <= 2", // (its order not shown)
            "SELECT * FROM (SELECT *, sum(price) OVER (PARTITION BY auction ORDER BY price) AS r FROM bid) WHERE r <= 2",
            "SELECT auction, price FROM bid ORDER BY price LIMIT 3 OFFSET 1",
            "SELECT auction, sum(price) AS p FROM bid GROUP BY auction ORDER BY p LIMIT 3", // (the sums move as rows come)
            "SELECT auction, price FROM bid WHERE at < CAST(now() AS BIGINT) ORDER BY price LIMIT 3",
            "SELECT auction FROM bid ORDER BY price LIMIT 3", // (its order not shown)
        ] {
            assert_eq!(Top::of(&planned(sql).await), None, "{sql}");
        }
    }

    fn rows(schema: &SchemaRef, cols: &[(&str, Vec<i64>)]) -> RecordBatch {
        let n = cols[0].1.len();
        let columns = schema.fields().iter().map(|f| match cols.iter().find(|(c, _)| c == f.name()) {
            Some((_, v)) => Arc::new(Int64Array::from(v.clone())) as ArrayRef,
            None => datafusion::arrow::array::new_null_array(f.data_type(), n),
        });
        RecordBatch::try_new(schema.clone(), columns.collect()).unwrap()
    }

    /// A first-rows run's rows: the new keys' and the first of the others.
    fn both((fresh, first): (RecordBatch, RecordBatch)) -> RecordBatch { concat_batches(&fresh.schema(), [&fresh, &first]).unwrap() }

    fn sorted(b: &RecordBatch) -> Vec<String> {
        let mut out: Vec<String> = (0..b.num_rows()).map(|i| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, i).unwrap()).collect::<Vec<_>>().join(",")).collect();
        out.sort();
        out
    }

    #[test]
    fn a_keys_first_rows_come_from_its_kept_rows_and_the_added_ones() {
        let schema = Arc::new(Schema::new(["k", "price", "place"].map(|c| Field::new(c, DataType::Int64, true)).to_vec()));
        let top = |rank| Top { by: vec!["k".into()], order: vec![("price".into(), desc())], n: 2, rank, ranked: Some("place".into()), commit: None };
        // key 1 kept 9 and 7; the change adds 8 (goes in second), 3 (stays out); key 2 is new: its added rows as they came.
        let kept = rows(&schema, &[("k", vec![1, 1]), ("price", vec![9, 7]), ("place", vec![1, 2])]);
        let added = rows(&schema, &[("k", vec![1, 1, 2]), ("price", vec![8, 3, 5]), ("place", vec![1, 2, 1])]);
        assert_eq!(sorted(&both(top(Rank::Row).kept(&schema, &[kept.clone()], &[added]).unwrap())), ["1,8,2", "1,9,1", "2,5,1"]);
        // ties: rank() keeps every row tied within n, dense_rank() every row of the first n values
        let kept = rows(&schema, &[("k", vec![1, 1, 1]), ("price", vec![9, 7, 7]), ("place", vec![1, 2, 2])]);
        let added = rows(&schema, &[("k", vec![1, 1]), ("price", vec![9, 8]), ("place", vec![1, 2])]);
        assert_eq!(sorted(&both(top(Rank::Rank).kept(&schema, &[kept.clone()], &[added.clone()]).unwrap())), ["1,9,1", "1,9,1"]);
        assert_eq!(sorted(&both(top(Rank::Dense).kept(&schema, &[kept], &[added]).unwrap())), ["1,8,2", "1,9,1", "1,9,1"]);
        // the first rows of all: no key
        let all = Top { by: vec![], order: vec![("price".into(), desc())], n: 2, rank: Rank::Row, ranked: None, commit: None };
        let kept = rows(&schema, &[("k", vec![1, 2]), ("price", vec![9, 7])]);
        let added = rows(&schema, &[("k", vec![3]), ("price", vec![8])]);
        assert_eq!(sorted(&both(all.kept(&schema, &[kept], &[added]).unwrap())), ["1,9,", "3,8,"]);
    }

    #[tokio::test]
    async fn the_changes_first_rows_are_counted_from_the_rows_under_the_window() {
        let plan = planned("SELECT * FROM (SELECT auction, price, rank() OVER (PARTITION BY auction ORDER BY price DESC) AS place FROM bid WHERE price > 1) WHERE place <= 2").await;
        let (input, shown) = Top::beneath(&plan).expect("a first-rows window");
        assert_eq!(shown, [Some(0), Some(2), None]); // (auction and price as the rows under it have them; the rank counted)
        assert!(matches!(input, LogicalPlan::Filter(_)), "{input}");
        let under = Arc::new(Schema::new(["auction", "bidder", "price", "at"].map(|c| Field::new(c, DataType::Int64, true)).to_vec()));
        let b = |a: Vec<i64>, p: Vec<i64>| RecordBatch::try_new(under.clone(), vec![Arc::new(Int64Array::from(a.clone())), Arc::new(Int64Array::from(a.clone())), Arc::new(Int64Array::from(p)), Arc::new(Int64Array::from(a))]).unwrap();
        let view = Arc::new(Schema::new(vec![Field::new("auction", DataType::Int64, true), Field::new("price", DataType::Int64, true), Field::new("place", DataType::UInt64, false)]));
        let top = Top::of(&plan).unwrap();
        let rows = top.rows(&view, &[b(vec![1, 1, 2], vec![5, 9, 4]), b(vec![1, 1], vec![9, 2])], &shown).unwrap();
        assert_eq!(sorted(&rows), ["1,9,1", "1,9,1", "2,4,1"]);
        assert_eq!(Top::beneath(&planned("SELECT auction, price FROM bid ORDER BY price LIMIT 3").await), None);
    }

    #[test]
    fn kept_rows_read_with_system_columns_fit_the_view() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true), Field::new("price", DataType::Int64, true)]));
        let read = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true), Field::new("price", DataType::Int64, true), Field::new("_row_id", DataType::Int64, true)]));
        let kept = RecordBatch::try_new(read, vec![Arc::new(StringArray::from(vec!["a"])), Arc::new(Int64Array::from(vec![4])), Arc::new(Int64Array::from(vec![17]))]).unwrap();
        let added = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a", "b"])), Arc::new(Int64Array::from(vec![6, 1]))]).unwrap();
        let top = Top { by: vec!["k".into()], order: vec![("price".into(), desc())], n: 1, rank: Rank::Row, ranked: None, commit: None };
        assert_eq!(sorted(&both(top.kept(&schema, &[kept], &[added]).unwrap())), ["a,6", "b,1"]);
    }
}
