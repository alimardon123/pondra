//! The changes of a live view of totals (ADR-213): each group that changed, once, as its newest row.
//!
//! A GROUP BY view kept from each change has no rows that came or went: its log holds what each write added to its groups
//! (partial rows), and a marker for each group worked out again. So its changes are a keyed table's, the group being the key:
//! an `upsert` with the group's row, or a `delete` with the group's own columns where it has no row left, and the commit that
//! touched it last. That is one table at one commit, not a list of what happened: a group touched a thousand times is one
//! row, the values between are said nowhere, and a bound on `_version` keeps the groups whose newest change lies within it.
//! A reader that goes on from the last commit it read has every group's newest row, whatever it missed between.
use crate::codes::coded;
use crate::store::{Lake, TableMeta};
use crate::text::{UPDATED, VERSION};
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StringArray, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::sql::sqlparser::ast;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

/// The name the finish gives a group's key beside its answer's columns: no column of a view has it.
const BESIDE: &str = "\u{1}key";

/// The columns of the changes of the view whose table is `meta`: its answer's, `_version`, `_updated_at`, and the feed's own two.
pub(crate) fn schema(meta: &TableMeta) -> Result<SchemaRef> {
    let shown = meta.described();
    let mut fields: Vec<_> = shown.typed_schema()?.fields().iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))).collect(); // (a delete's are NULL)
    fields.extend([Field::new(VERSION, DataType::Int64, true), Field::new(UPDATED, crate::sys::time(), true)].map(Arc::new));
    Ok(crate::change::with_feeds_own(&shown, fields))
}

/// For each key of the groups of `view` (its table `meta`), the place in its answer of the column that shows it. Refused where a
/// change of a group can't be told as a row of the answer: one that doesn't show its group, or that depends on other groups.
pub(crate) fn shown(view: &str, meta: &TableMeta) -> Result<Vec<usize>> {
    let Some(f) = &meta.finish else {
        let own = meta.schema()?;
        return meta.key.iter().map(|k| own.index_of(k).with_context(|| format!("no key column {k}"))).collect();
    };
    let q = crate::expander::parse_query(&f.sql)?;
    let ast::SetExpr::Select(s) = q.body.as_ref() else { anyhow::bail!("a finish that is no SELECT: {}", f.sql) };
    let refused = |why: String| coded("0A000", format!("{view}'s changes can't be followed: {why}, or give {view} a SCHEDULE: it then compares its whole answers"));
    let window = crate::walk::visit_expressions(&q, |e| match e {
        ast::Expr::Function(f) if f.over.is_some() => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    if q.limit_clause.is_some() || q.fetch.is_some() || window.is_break() {
        return Err(refused("a row of it depends on other groups than its own (by a LIMIT or a window function), so one group's change doesn't say which rows change. Keep the totals in a view without that and follow it".into()));
    }
    meta.key.iter().map(|k| {
        let shows = |item: &ast::SelectItem| matches!(item, ast::SelectItem::ExprWithAlias { expr, .. } if column(expr) == Some(k.as_str()));
        s.projection.iter().position(shows).ok_or_else(|| refused(format!("its answer leaves out {}, by which it groups, so a change can't say which row it is. Add it to the SELECT", group(meta, k))))
    }).collect()
}

/// The column `e` answers as it is, or cast to the answer's type (`finish::Split::finish`).
fn column(e: &ast::Expr) -> Option<&str> {
    match e {
        ast::Expr::Identifier(i) => Some(&i.value),
        ast::Expr::Nested(e) => column(e),
        ast::Expr::Function(f) if crate::text::object(&f.name) == "arrow_cast" => match &f.args {
            ast::FunctionArguments::List(l) => match l.args.first() {
                Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))) => column(e),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// A key as a refusal names it: `__key_1` is a name of ours, for an expression.
fn group(meta: &TableMeta, key: &str) -> String {
    match key.strip_prefix("__key_") {
        Some(n) => format!("what its GROUP BY works out ({n} of {})", meta.key.len()),
        None => key.to_string(),
    }
}

/// The groups `rows` name: a row each, oldest change first, `rows` their keys, `_version`, `_updated_at` and who changed them;
/// and each one's row, by its key's bytes.
struct Touched {
    rows: RecordBatch,
    at: HashMap<Vec<u8>, usize>,
}

/// A key's columns as bytes that are the same for values SQL calls equal.
struct Keys {
    fields: Vec<Arc<Field>>,
    rows: RowConverter,
}

impl Keys {
    fn of(meta: &TableMeta) -> Result<Keys> {
        let own = meta.typed_schema()?;
        let fields = meta.key.iter().map(|k| Ok(own.fields()[own.index_of(k)?].clone())).collect::<Result<Vec<_>>>()?;
        let rows = RowConverter::new(fields.iter().map(|f| SortField::new(f.data_type().clone())).collect())?;
        Ok(Keys { fields, rows })
    }

    /// Each row's key, from `columns`, one a key.
    fn bytes(&self, columns: &[ArrayRef]) -> Result<Vec<Vec<u8>>> {
        let spelled = columns.iter().zip(&self.fields).map(|(c, f)| {
            let c = datafusion::arrow::compute::cast(c, f.data_type())?;
            crate::sql_order::one_spelling(f, &c)
        }).collect::<datafusion::common::Result<Vec<_>>>()?;
        Ok(self.rows.convert_columns(&spelled)?.iter().map(|r| r.as_ref().to_vec()).collect())
    }
}

/// The groups of `view` that the commits in (after, end] touched, each by the newest that did, where that is `upto` or before.
async fn touched(lake: &Lake, view: &str, meta: &TableMeta, keys: &Keys, (after, end, upto): (u64, u64, Option<u64>)) -> Result<Touched> {
    let mut fields = keys.fields.clone();
    fields.extend([Field::new(VERSION, DataType::Int64, true), Field::new(UPDATED, crate::sys::time(), true)].map(Arc::new));
    let only: SchemaRef = Arc::new(Schema::new(fields.clone()));
    let mut rows = crate::query::tail_in(lake, view, meta, (after, end), &only).await?;
    fields.push(Arc::new(crate::query::changed_by_field(crate::query::WHO)));
    let whole: SchemaRef = Arc::new(Schema::new(fields));
    // (a commit that put other files in its files' place: the groups those held)
    for gone in crate::change::taken_out_by(lake, view, after, Some(end), true).await? {
        rows.push(crate::query::conform(&gone, &whole)?);
    }
    let of = keys.fields.len();
    let mut newest: HashMap<Vec<u8>, (i64, usize, usize)> = HashMap::new();
    for (b, batch) in rows.iter().enumerate() {
        let versions = batch.column(of).as_primitive::<Int64Type>();
        for (i, key) in keys.bytes(&batch.columns()[..of])?.into_iter().enumerate() {
            let at = (versions.value(i), b, i);
            newest.entry(key).and_modify(|was| *was = at.max(*was)).or_insert(at);
        }
    }
    let mut kept: Vec<_> = newest.into_iter().filter(|(_, (version, ..))| upto.is_none_or(|upto| *version as u64 <= upto)).collect();
    kept.sort_unstable_by_key(|(_, at)| *at);
    let places: Vec<(usize, usize)> = kept.iter().map(|(_, (_, b, i))| (*b, *i)).collect();
    let rows = match places.is_empty() {
        true => RecordBatch::new_empty(whole),
        false => datafusion::arrow::compute::interleave_record_batch(&rows.iter().collect::<Vec<_>>(), &places)?,
    };
    Ok(Touched { rows, at: kept.into_iter().enumerate().map(|(row, (key, _))| (key, row)).collect() })
}

/// The changes of GROUP BY view `view` (its table `meta`) that the commits in (after, upto] made, as of commit `at` (None: now):
/// the groups whose newest change is one of those, each once (`schema`), oldest change first.
pub(crate) async fn feed(lake: &Lake, view: &str, meta: &TableMeta, after: u64, upto: Option<u64>, at: Option<u64>) -> Result<Vec<RecordBatch>> {
    let shown = shown(view, meta)?;
    // (read as of the commit the view's files hold at least: a fold can't be read as it was before. A group touched between the two is
    // left for the read after this one, as its newest change is past `at`)
    let at = at.unwrap_or_else(|| lake.visible());
    let end = at.max(meta.tiered);
    let keys = Keys::of(meta)?;
    let touched = touched(lake, view, meta, &keys, (after.max(meta.begins()), end, Some(upto.map_or(at, |u| u.min(at))))).await?;
    let (rows, of) = (touched.rows.num_rows(), keys.fields.len());
    if rows == 0 {
        return Ok(vec![]);
    }
    let named = touched.rows.project(&(0..of).collect::<Vec<_>>())?;
    let parts = crate::rerun::parts_of(lake, view, meta, named, end, &crate::views::own_work(lake).1).await?;
    // (its log folded into its files past `end` meanwhile: those parts may hold later changes)
    if let Some(now) = lake.cat.meta(&crate::store::table_key(view)).await?.filter(|now| now.tiered > end) {
        return Box::pin(feed(lake, view, &now, after, upto, Some(at))).await;
    }
    let (answer, own) = finished(lake, meta, parts).await?;
    let mut place = vec![None; rows];
    for (i, key) in keys.bytes(&own)?.iter().enumerate() {
        place[*touched.at.get(key).context("a group that wasn't asked for")?] = Some(i as u32);
    }
    let gone = BooleanArray::from_iter(place.iter().map(|p| Some(p.is_none())));
    let place = UInt32Array::from(place);
    let mut columns = answer.columns().iter().map(|c| datafusion::arrow::compute::take(c, &place, None)).collect::<datafusion::arrow::error::Result<Vec<_>>>()?;
    for (key, &i) in shown.iter().enumerate() {
        let own = datafusion::arrow::compute::cast(touched.rows.column(key), columns[i].data_type())?;
        columns[i] = datafusion::arrow::compute::kernels::zip::zip(&gone, &own, &columns[i])?;
    }
    let answer = RecordBatch::try_new(nullable(&answer.schema()), columns)?;
    let answer = match meta.finish {
        Some(_) => answer,
        None => meta.to_logical(&answer)?, // (under the names SQL knows)
    };
    // (the columns by their names: the answer's, then the change's own)
    let mut fields = answer.schema().fields().to_vec();
    let mut columns = answer.columns().to_vec();
    let kinds: ArrayRef = Arc::new(StringArray::from_iter_values(gone.values().iter().map(|gone| if gone { "delete" } else { "upsert" })));
    let own = [(VERSION, touched.rows.column(of).clone()), (UPDATED, touched.rows.column(of + 1).clone()), (crate::change::CHANGE_TYPE, kinds), (crate::text::CHANGED_BY, touched.rows.column(of + 2).clone())];
    for (name, column) in own {
        if answer.schema().index_of(name).is_err() { // (a column of the view's of that name is the one it shows)
            fields.push(Arc::new(Field::new(name, column.data_type().clone(), true)));
            columns.push(column);
        }
    }
    Ok(vec![crate::query::conform(&RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?, &schema(meta)?)?])
}

fn nullable(s: &Schema) -> SchemaRef { Arc::new(Schema::new(s.fields().iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))).collect::<Vec<_>>())) }

/// The rows a view (its table `meta`) shows of `parts`, some groups' merged partial rows, and each one's key.
async fn finished(lake: &Lake, meta: &TableMeta, parts: RecordBatch) -> Result<(RecordBatch, Vec<ArrayRef>)> {
    let of = |b: &RecordBatch, name: &dyn Fn(usize, &str) -> String| meta.key.iter().enumerate().map(|(i, k)| b.column_by_name(&name(i, k)).cloned().with_context(|| format!("no key column {k}"))).collect::<Result<Vec<_>>>();
    let Some(f) = &meta.finish else {
        let own = of(&parts, &|_, k| k.to_string())?;
        return Ok((parts, own));
    };
    let mut q = crate::expander::parse_query(&f.sql)?;
    let ast::SetExpr::Select(s) = q.body.as_mut() else { anyhow::bail!("a finish that is no SELECT: {}", f.sql) };
    let answers = s.projection.len();
    s.projection.extend(meta.key.iter().enumerate().map(|(i, k)| ast::SelectItem::ExprWithAlias {
        expr: ast::Expr::Identifier(ast::Ident::with_quote('"', k)),
        alias: ast::Ident::with_quote('"', format!("{BESIDE}{i}")),
    }));
    let aux = lake.session();
    aux.register_table(crate::finish::PARTIAL, Arc::new(datafusion::datasource::MemTable::try_new(parts.schema(), vec![vec![parts]])?))?;
    let rows = aux.sql(&crate::text::print(&q)).await?;
    let schema: SchemaRef = Arc::new(rows.schema().as_arrow().clone());
    let rows = datafusion::arrow::compute::concat_batches(&schema, &rows.collect().await?)?;
    let own = of(&rows, &|i, _| format!("{BESIDE}{i}"))?;
    Ok((rows.project(&(0..answers).collect::<Vec<_>>())?, own))
}
