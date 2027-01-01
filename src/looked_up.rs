//! The rows of other tables that a change's rows meet, found by their keys (ADR-216, invariant 687).
//!
//! A view over a join works each write's rows out beside the tables they are joined to. Read as tables, those are read through a plan
//! made anew for each write, which costs more than the work: one row of a table joined to another by its key took 2.5 ms to plan and
//! a third of that to run. Where every such table is met by its whole key, its rows are looked up by it, as a point read's are, and
//! the view's query runs over the change's rows and those alone, through the plan kept for it (`fresh::run_in`).
//!
//! A row left out meets none of the rows the query is run over, so it is in no row of the answer: each table is found from one found
//! before it, through an equality that the rows of the answer hold, or that an outer join's ON asks of the side it pads (`given`).
use crate::rerun::{key_kind, nulled, under_joins};
use crate::store::{table_key, Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat, take};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{Column, JoinType};
use datafusion::logical_expr::LogicalPlan;
use std::collections::HashSet;
use std::sync::Arc;

/// The most rows of a change whose tables beside are looked up: planning is little beside the work of more.
const MANY: usize = 8192;

/// A table a query reads beside a change's rows, as it was when the query was planned: a plan made over another shape is made again.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Table {
    pub name: String,
    key: Vec<String>,
    pub columns: Fields,
    /// Its rows can be looked up by its key (`serve::found_many`).
    by_key: bool,
}

impl Table {
    fn of(name: &str, meta: &TableMeta) -> Result<Table> {
        let columns = meta.sql_schema()?.fields().clone();
        // (a key is looked up by its bytes: not a jsonb's, whose 1.0 is a key's 1)
        let plain = meta.key.iter().all(|k| columns.find(k).is_some_and(|(_, f)| !crate::sql_order::split(f)));
        let by_key = plain && crate::serve::pointable(meta) && crate::txn::point_table(name, meta) && crate::serve::batched(meta, 1);
        Ok(Table { name: name.to_string(), key: meta.key.clone(), columns, by_key })
    }
}

/// How a table's rows are found: by its key, each of whose columns is equal to a column of a table before it.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Met {
    /// Its place among the query's tables: 0 is the change, then those beside it.
    table: usize,
    /// For each column of its key, the table and the column that give its value.
    by: Vec<(usize, String)>,
}

/// The tables `sql` reads beside `source`, all of this lake and each read as it is. None: it reads something else.
pub(crate) async fn beside(lake: &Lake, sql: &str, source: &str) -> Result<Option<Vec<Table>>> {
    let (names, elsewhere) = crate::rerun::reads(lake, sql, source).await?;
    let mut tables = vec![];
    for name in names.iter().filter(|n| *n != source) {
        match lake.cat.meta(&table_key(name)).await? {
            Some(meta) => tables.push(Table::of(name, &meta)?),
            None => return Ok(None),
        }
    }
    Ok(Some(tables).filter(|t| !elsewhere && !t.is_empty()))
}

/// How the rows of `tables` are found from a change's, in the order they are, by `plan`, a query over a plain join of them (below its
/// GROUP BY, if it has one), each table a scan that `place` knows. None: one is read twice, or by a subquery, isn't met by its whole key,
/// or the change's rows are padded with NULLs, where its own absence gives rows.
pub(crate) fn met(plan: &LogicalPlan, tables: &[Table], place: &dyn Fn(&LogicalPlan) -> Option<usize>) -> Option<Vec<Met>> {
    let asks = |n: &LogicalPlan| n.expressions().iter().any(crate::rules_of_change::holds_subquery);
    if !tables.iter().all(|t| t.by_key) || crate::optimize::any_own_step(plan, &mut |n| asks(n)) {
        return None;
    }
    let below = crate::rerun::aggregate(plan).map_or(plan, |a| a.input.as_ref());
    let (mut leaves, mut pairs, mut outer) = (vec![], vec![], vec![]);
    under_joins(below, &mut leaves, &mut pairs, &mut outer).ok()?;
    let places: Vec<usize> = leaves.iter().map(|l| place(l)).collect::<Option<_>>()?;
    if places.len() != tables.len() + 1 || (0..places.len()).any(|t| !places.contains(&t)) {
        return None;
    }
    let change = places.iter().position(|p| *p == 0)?;
    if nulled(below, leaves[change]) > 0 {
        return None;
    }
    // (each equality from a column whose rows are found to one of a table to find: two types compare as neither's keys do)
    let leaf = |c: &Column| leaves.iter().position(|l| l.schema().has_column(c));
    let kind = |i: usize, c: &Column| leaves[i].schema().qualified_field_from_column(c).ok().map(|(_, f)| key_kind(f.data_type()));
    let mut equal: Vec<((usize, &str), (usize, &str))> = vec![];
    for ((a, b), inner) in pairs.iter().map(|p| (p, true)).chain(outer.iter().map(|p| (p, false))) {
        let (Some(i), Some(j)) = (leaf(a), leaf(b)) else { continue };
        if i == j || kind(i, a).is_none() || kind(i, a) != kind(j, b) {
            continue;
        }
        let (x, y) = ((places[i], a.name.as_str()), (places[j], b.name.as_str()));
        if inner || given(below, leaves[i], leaves[j]) {
            equal.push((x, y));
        }
        if inner || given(below, leaves[j], leaves[i]) {
            equal.push((y, x));
        }
    }
    let (mut found, mut out) = (vec![0], vec![]);
    while out.len() < tables.len() {
        let next = tables.iter().enumerate().map(|(i, t)| (i + 1, t)).filter(|(i, _)| !found.contains(i)).find_map(|(i, t)| {
            let by = t.key.iter().map(|k| equal.iter().find(|((from, _), to)| *to == (i, k.as_str()) && found.contains(from)).map(|((from, c), _)| (*from, c.to_string())));
            Some(Met { table: i, by: by.collect::<Option<Vec<_>>>()? })
        })?;
        found.push(next.table);
        out.push(next);
    }
    Some(out)
}

/// Does the outer join where `from` and `to`, two tables under `p`, come together keep every row of `from`'s side, and pad `to`'s? What
/// its ON asks of the two then says which rows of `to` are met.
fn given(p: &LogicalPlan, from: &LogicalPlan, to: &LogicalPlan) -> bool {
    let holds = |side: &LogicalPlan, leaf: &LogicalPlan| crate::optimize::any_own_step(side, &mut |n| std::ptr::eq(n, leaf));
    match p {
        LogicalPlan::Join(j) => match (holds(&j.left, from), holds(&j.left, to)) {
            (true, true) => given(&j.left, from, to),
            (false, false) => given(&j.right, from, to),
            (true, false) => j.join_type == JoinType::Left,
            (false, true) => j.join_type == JoinType::Right,
        },
        _ => p.inputs().first().is_some_and(|below| given(below, from, to)),
    }
}

/// What `found` says of the rows a query is run over.
pub(crate) enum Found {
    /// By table: the change's, and those beside it that they meet.
    Rows(Vec<Vec<RecordBatch>>),
    /// They aren't looked up: the query says so (`met`), they are too many, or others were written all the while.
    Unread,
    /// A table has another shape than the query was planned with, or is gone.
    Reshaped,
}

/// The rows of `tables` that `rows`, a change's, meet (`met`; None: they aren't looked up), all as of one commit.
pub(crate) async fn found(lake: &Lake, tables: &[Table], met: Option<&Vec<Met>>, rows: &[RecordBatch]) -> Result<Found> {
    if tables.is_empty() {
        return Ok(met.map_or(Found::Unread, |_| Found::Rows(vec![rows.to_vec()])));
    }
    let keys: Vec<String> = tables.iter().map(|t| table_key(&t.name)).collect();
    for _ in 0..3 {
        let (entries, end) = lake.get_ended(&keys).await?;
        let mut metas = vec![];
        for ((t, key), raw) in tables.iter().zip(&keys).zip(entries) {
            match raw.map(|raw| lake.cat.parsed(key, &raw)).transpose()? {
                Some(meta) if Table::of(&t.name, &meta)? == *t => metas.push(meta),
                _ => return Ok(Found::Reshaped),
            }
        }
        let Some(met) = met.filter(|_| rows.iter().map(|b| b.num_rows()).sum::<usize>() <= MANY) else { break };
        let Some(all) = by_key(lake, tables, &metas, met, rows).await? else { break };
        // (one table's rows are of one commit by themselves; two tables' where none came while they were read)
        if tables.len() == 1 || lake.visible() == end {
            return Ok(Found::Rows(all));
        }
    }
    Ok(Found::Unread)
}

/// `rows`, and the rows of each of `tables` (their entries `metas`) that they meet, by table. None: they are too many to look up.
async fn by_key(lake: &Lake, tables: &[Table], metas: &[Arc<TableMeta>], met: &[Met], rows: &[RecordBatch]) -> Result<Option<Vec<Vec<RecordBatch>>>> {
    let mut all = vec![vec![]; tables.len() + 1];
    all[0] = rows.to_vec();
    for m in met {
        let (table, meta) = (&tables[m.table - 1], metas[m.table - 1].logical_ref());
        let types = crate::serve::key_types(&meta)?;
        let keys = m.by.iter().zip(&types).map(|((from, c), t)| column(&all[*from], c, t)).collect::<Result<Vec<_>>>()?;
        let Some(keys) = once(&keys)? else { continue };
        if !crate::serve::batched(&meta, keys[0].len()) || crate::serve::planned_sooner(lake, &meta, keys[0].len()) {
            return Ok(None);
        }
        let (rows, _) = crate::serve::found_many(lake, &table.name, &meta, &keys, &crate::txn::row_schema(&meta)?).await?;
        all[m.table] = vec![rows];
    }
    Ok(Some(all))
}

/// Column `name` of `rows`, one array of type `t`.
fn column(rows: &[RecordBatch], name: &str, t: &DataType) -> Result<ArrayRef> {
    let one = Arc::new(Schema::new(vec![Field::new(name, t.clone(), true)]));
    let parts = rows.iter().map(|b| Ok(crate::query::conform(b, &one)?.column(0).clone())).collect::<Result<Vec<_>>>()?;
    match parts.is_empty() {
        true => Ok(datafusion::arrow::array::new_empty_array(t)),
        false => Ok(concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?),
    }
}

/// `keys` (a column of the key each), each key once and none with a NULL, which no row's key equals. None: no key is left.
fn once(keys: &[ArrayRef]) -> Result<Option<Vec<ArrayRef>>> {
    let converter = RowConverter::new(keys.iter().map(|k| SortField::new(k.data_type().clone())).collect())?;
    let texts = converter.convert_columns(keys)?;
    let mut seen = HashSet::new();
    let whole = |i: usize| keys.iter().all(|k| k.is_valid(i));
    let kept: UInt32Array = (0..texts.num_rows()).filter(|&i| whole(i) && seen.insert(texts.row(i))).map(|i| i as u32).collect();
    if kept.is_empty() {
        return Ok(None);
    }
    Ok(Some(keys.iter().map(|k| take(k, &kept, None)).collect::<std::result::Result<_, _>>()?))
}
