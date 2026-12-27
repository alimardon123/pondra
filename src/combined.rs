//! A kept GROUP BY's answers, read as one scan (ADR-148).
//!
//! The table of a view that groups (`TableMeta::merge`) holds partial rows: each run adds those of the groups its new rows touched,
//! and a read adds up what a group has of them. Every read grouped all rows of all parts for it, a million groups for the thousand
//! that came since: 40 ms and all cores, where the rows, once there is one a group, are summed in one.
//!
//! But a generation of files holds a key once (614): its row is the group's answer wherever no other part has the key. So a read is
//! a scan of the biggest generation that leaves out the keys the others have (`left_out::Takes::Apart`), and those keys' rows, of all
//! parts, combined by a GROUP BY as before (`Takes::Theirs`: the few rows of the biggest it needs, found by key). A file whose
//! keys lie apart from all other parts' takes no part in it, wherever it is: a view by day, or of ids that only grow, reads as an
//! append table. A filter on an answer goes into the scan, and a top N's bound, which a GROUP BY kept above itself.
//!
//! A group that a change had worked out again has a marker beside its new row (`TableMeta::resets`): which of its rows are gone. The
//! markers are few, and are read once (`Markers`); a row that stands at or before its group's is no part of the third.
//!
//! NULL is a group as any other. A whole number's or a date's is no key of a set: rows with none are always combined. A biggest generation that isn't in
//! memory would be read twice, so it is combined whole, once, until it is; and so it is in a frugal session, whose GROUP BY goes to
//! disk where the keys held here don't, and where the others' rows are many beside its own.
//!
//! For a view grouped by what tells rows apart, as `newest`; another's is read by the query it was (`query::latest_sql`).
use crate::bounds::Ranged;
use crate::in_turn::Kept;
use crate::left_out::{KeysOf, KeysRead, LeftOut, Takes};
use crate::nested_rows::ForAll;
use crate::newest::{alone, Newest, NewestExec, Stays};
use crate::row_keys::{hashes, Numbered, RowKeys};
use crate::store::{DataFile, RESET};
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{filter_record_batch, is_not_null};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, UInt64Type};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::{internal_datafusion_err, internal_err, ColumnStatistics, DFSchema, HashMap as Keyed, Statistics};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as Ran};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{FunctionRegistry, TaskContext};
use datafusion::logical_expr::{ident, lit, AggregateUDF, Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr::utils::conjunction_opt;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use futures::{FutureExt, TryStreamExt};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// A merge table as a statement reads it: a row a key, its partial rows combined (`query::live` is asked above, and a view's finish).
pub(crate) struct Combined {
    of: Newest,
    /// What combines each column, but the key.
    by: HashMap<String, Arc<AggregateUDF>>,
    files: OnceLock<Files>,
    /// Its columns, less its markers' (the last of `Newest`'s), whose place is `width`.
    schema: SchemaRef,
    width: usize,
    /// Its markers, by the filters on the key they were asked with.
    markers: Mutex<HashMap<String, Arc<Markers>>>,
}

/// A view's markers: of each group that has any, the commit up to which its rows are gone. Read once for all its scans.
#[derive(Debug)]
struct Markers {
    rows: Arc<dyn ExecutionPlan>, // (the key and the marker, of the log and of every file that may hold one)
    gone: ForAll<Arc<Gone>>,
}

#[derive(Debug)]
struct Gone {
    upto: Keyed<Option<i64>, i64>, // (by the number that stands for the key, `row_keys::Numbered`)
    keys: Option<RowKeys>,         // (the keys that are no numbers: each one's place is its number)
    _room: MemoryReservation,
}

impl Gone {
    /// Which of the rows whose key is `key` stand past its marker, `at` saying where each does.
    fn past(&self, key: &[ArrayRef], at: impl Fn(usize) -> i64) -> Ran<BooleanBuffer> {
        let n = key.first().map_or(0, |c| c.len());
        let Some(keys) = &self.keys else {
            let own = Numbered::default().of(key)?;
            return Ok(BooleanBuffer::collect_bool(n, |i| self.upto.get(&own[i]).is_none_or(|upto| at(i) > *upto)));
        };
        let mut past = vec![true; n];
        for (row, place) in keys.met(key, &hashes(key)?, true)? {
            past[row as usize] = self.upto.get(&Some(place.into())).is_none_or(|upto| at(row as usize) > *upto);
        }
        Ok(past.into())
    }
}

impl Markers {
    fn read(&self, ctx: &Arc<TaskContext>) -> BoxFuture<'static, Ran<()>> {
        let (rows, ctx) = (self.rows.clone(), ctx.clone());
        let gone = self.gone.get(move || async move {
            let room = MemoryConsumer::new("Markers").register(ctx.memory_pool());
            let mut rows = crate::in_task::rows(rows, ctx)?;
            let (mut upto, mut numbers) = (Keyed::new(), Numbered::default());
            while let Some(b) = rows.try_next().await? {
                let marks = b.column(b.num_columns() - 1);
                if marks.null_count() == marks.len() {
                    continue;
                }
                // (the log's rows are here whole, and most are no marker)
                let some = filter_record_batch(&b, &is_not_null(marks)?)?;
                let (marks, key) = some.columns().split_last().ok_or_else(|| internal_datafusion_err!("markers without a column"))?;
                for (key, at) in numbers.of(key)?.into_iter().zip(marks.as_primitive::<Int64Type>().values()) {
                    upto.entry(key).and_modify(|of: &mut i64| *of = (*at).max(*of)).or_insert(*at);
                }
                room.try_resize(upto.capacity() * 32 + numbers.size())?;
            }
            let keys = numbers.keys()?.map(|keys| {
                let held = keys.iter().map(|c| c.get_array_memory_size()).sum::<usize>();
                room.try_resize(upto.capacity() * (32 + RowKeys::BYTES) + held)?;
                RowKeys::of(vec![keys], None)
            });
            Ok(Arc::new(Gone { upto, keys: keys.transpose()?, _room: room }))
        }.boxed());
        gone.map(|gone| gone.map(|_| ())).boxed()
    }
}

/// The rows that are no marker, and that stand past their group's newest one.
#[derive(Debug)]
struct Standing {
    marker: Option<usize>, // (the markers' column; None: none of these rows is one)
    past: Option<(Arc<Markers>, Vec<usize>, Place)>, // (the markers that may take these rows back, and the key's columns)
}

/// Where rows stand in the table's log.
#[derive(Debug, Clone, Copy)]
enum Place {
    /// All at that commit: a file's.
    At(u64),
    /// Each where that column says (`log::ord`): the log's own.
    Said(usize),
}

impl Stays for Standing {
    fn ready(&self, ctx: &Arc<TaskContext>) -> Option<BoxFuture<'static, Ran<()>>> {
        self.past.as_ref().filter(|(markers, ..)| markers.gone.known().is_none()).map(|(markers, ..)| markers.read(ctx))
    }

    fn stay(&self, rows: &RecordBatch) -> Ran<Kept> {
        let n = rows.num_rows();
        let own = self.marker.map(|c| rows.column(c)).filter(|c| c.null_count() < n);
        let own = own.map(|c| c.nulls().map_or_else(|| BooleanBuffer::new_unset(n), |valid| !valid.inner()));
        let Some((markers, key, place)) = &self.past else { return Ok(own.map_or(Kept::All, Kept::of)) };
        let Some(gone) = markers.gone.known() else { return internal_err!("rows stand by markers that weren't read") };
        if gone.upto.is_empty() {
            return Ok(own.map_or(Kept::All, Kept::of));
        }
        let said = match place {
            Place::Said(c) => Some(rows.column(*c).as_primitive::<UInt64Type>().values()),
            Place::At(_) => None,
        };
        let at = |i: usize| match place {
            Place::At(at) => *at as i64,
            Place::Said(_) => said.map_or(0, |said| (said[i] >> crate::log::ORD_BITS) as i64),
        };
        let past = gone.past(&key.iter().map(|&c| rows.column(c).clone()).collect::<Vec<_>>(), at)?;
        Ok(Kept::of(match own { Some(own) => &own & &past, None => past }))
    }

    fn said(&self, _: &Schema) -> String { if self.past.is_some() { "past its markers".into() } else { "no markers".into() } }

    fn whose(&self) -> String {
        let past = self.past.as_ref().map(|(markers, key, place)| format!("{:p} {key:?} {place:?}", Arc::as_ptr(markers)));
        format!("{:?} {past:?}", self.marker)
    }
}

/// A scan of some of its files.
struct Part {
    scan: Arc<dyn ExecutionPlan>,
    at: u64,      // (their place in the log)
    marked: bool, // (its last column is the markers')
}

/// A table's files, by whether another part of it may have a key of theirs.
struct Files {
    alone: Vec<DataFile>,
    /// Of those that may share keys: the generation with the most rows, and the others.
    biggest: Vec<DataFile>,
    others: Vec<DataFile>,
}

/// The least and greatest values of some ranges, each in order: how many of the ranges a range meets is told by two looks.
#[derive(Default)]
struct Spans {
    least: Vec<i64>,
    most: Vec<i64>,
}

impl Spans {
    fn of(ends: impl Iterator<Item = (i64, i64)>) -> Spans {
        let (mut least, mut most): (Vec<_>, Vec<_>) = ends.unzip();
        least.sort_unstable();
        most.sort_unstable();
        Spans { least, most }
    }

    fn met_by(&self, (from, to): (i64, i64)) -> usize { self.least.partition_point(|l| *l <= to) - self.most.partition_point(|m| *m < from) }
}

impl std::fmt::Debug for Combined {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Combined({})", self.of.name) }
}

/// Does a file's record say the range of `column`, its `i`th, or by keeping none that every value is NULL?
fn tells(f: &DataFile, i: usize, column: &Field) -> bool { f.nulls.is_some() && crate::manifest::ranged(i, column) }

/// So many rows or more are combined on every core. Fewer of the biggest generation's are combined with the others': sooner done than
/// telling them apart.
const MANY: usize = if cfg!(test) { 1000 } else { 32_768 };

impl Combined {
    /// `lake`: a session of the lake's own, whose functions combine the rows, whatever the asker's names stand for.
    pub(crate) fn of(of: Newest, lake: &SessionContext) -> Result<Combined> {
        let mut by = HashMap::new();
        for (c, kind) in &of.meta.merge {
            let name = crate::finish::merges(kind);
            let own = crate::sql_order::extreme_of(name, of.schema.field_with_name(c)?);
            by.insert(c.clone(), own.map_or_else(|| lake.udaf(name), Ok)?);
        }
        let width = of.schema.fields().len() - usize::from(of.meta.resets);
        let schema = Arc::new(of.schema.project(&(0..width).collect::<Vec<_>>())?);
        Ok(Combined { of, by, files: OnceLock::new(), schema, width, markers: Default::default() })
    }

    /// May this file hold a marker? (A marker is a number in a column that has none else. The files' columns are the table's, the
    /// system ones, then the markers'.)
    fn marked(&self, f: &DataFile) -> bool {
        let own = self.of.meta.columns().filter(|(c, _)| *c != RESET && !crate::text::NAMES.contains(c)).count();
        self.of.meta.resets && (!tells(f, own + crate::text::NAMES.len(), self.of.schema.field(self.width)) || f.range(RESET, &DataType::Int64).is_some())
    }

    /// The table's markers of those keys the filters `on_key` keep, where it may have any.
    async fn markers(&self, state: &dyn Session, on_key: &[Expr]) -> Ran<Option<Arc<Markers>>> {
        let marks = |b: &RecordBatch| b.column(self.width).null_count() < b.num_rows();
        let logged = self.of.meta.resets && self.of.log.as_ref().is_some_and(|log| log.rows.iter().any(marks));
        let files: Vec<DataFile> = self.of.generations.iter().flatten().filter(|f| self.marked(f)).cloned().collect();
        if !logged && files.is_empty() {
            return Ok(None);
        }
        let said = format!("{on_key:?}");
        let known = |all: &mut HashMap<String, Arc<Markers>>| {
            all.retain(|_, markers| !markers.gone.failed());
            all.get(&said).cloned()
        };
        if let Some(markers) = known(&mut self.markers.lock().unwrap_or_else(PoisonError::into_inner)) {
            return Ok(Some(markers));
        }
        let read = [&self.of.key[..], &[self.width]].concat();
        let mut rows: Vec<Arc<dyn ExecutionPlan>> = self.of.logged(&read, &[]).map_err(|e| DataFusionError::External(e.into()))?.into_iter().collect();
        let some = [on_key, &[ident(RESET).is_not_null()]].concat();
        rows.extend(self.of.scans(state, &files, &read, &some).await?);
        if rows.is_empty() {
            return Ok(None);
        }
        let markers = Arc::new(Markers { rows: UnionExec::try_new(rows)?, gone: ForAll::default() });
        Ok(Some(self.markers.lock().unwrap_or_else(PoisonError::into_inner).entry(said).or_insert(markers).clone()))
    }

    /// The scans that read the columns `read` of `files`, and the markers' last of those that may hold one; `apart`: files of other
    /// places in the log by other scans.
    async fn read(&self, state: &dyn Session, files: &[DataFile], read: &[usize], filters: &[Expr], apart: bool) -> Ran<Vec<Part>> {
        let mut alike: BTreeMap<(u64, bool), Vec<DataFile>> = BTreeMap::new();
        for f in files {
            alike.entry((if apart { f.ord } else { 0 }, self.marked(f))).or_default().push(f.clone());
        }
        let mut parts = vec![];
        for ((at, marked), files) in alike {
            let read = read.iter().copied().chain(marked.then_some(self.width)).collect();
            parts.extend(self.of.scans(state, &files, &read, filters).await?.into_iter().map(|scan| Part { scan, at, marked }));
        }
        Ok(parts)
    }

    /// The first `keep` columns of a part's rows that are no markers, and that none of `markers` takes back, by the key, the columns `key`.
    fn standing(&self, part: Part, keep: usize, markers: Option<&Arc<Markers>>, key: &[usize]) -> Ran<Arc<dyn ExecutionPlan>> {
        if !part.marked && markers.is_none() {
            return Ok(part.scan);
        }
        let marker = part.marked.then(|| part.scan.schema().fields().len() - 1);
        Ok(Arc::new(NewestExec::new(part.scan, Arc::new(Standing { marker, past: markers.map(|m| (m.clone(), key.to_vec(), Place::At(part.at))) }), keep)?))
    }

    /// A view with markers as the query that read it before, whose join goes to disk where memory is short: they are held here
    /// (`frugal`). None for a view that has none.
    pub(crate) fn by_query(&self) -> Result<Option<LogicalPlan>> {
        let of = &self.of;
        if !of.meta.resets {
            return Ok(None);
        }
        let ctx = of.session();
        let mut parts = vec![];
        if let Some(log) = &of.log {
            parts.push(ctx.read_table(Arc::new(MemTable::try_new(log.rows[0].schema(), vec![log.rows.clone()])?))?);
        }
        for generation in &of.generations {
            parts.push(ctx.read_table(Arc::new(of.files(generation)))?.with_column("_ord", lit(crate::log::ord(generation[0].ord, 0)))?);
        }
        let Some(rows) = parts.into_iter().map(Ok).reduce(|a, b| a?.union(b?)).transpose()? else { return Ok(None) };
        ctx.register_table("__raw", rows.into_view())?;
        // (planned at once: its table is held here)
        let Some(plan) = ctx.sql(&crate::query::latest_sql(&of.meta, "__raw", false, false)).now_or_never() else { return Ok(None) };
        // (typed here: the statement's own plan was, before this took its place)
        let (state, plan) = plan?.into_parts();
        Ok(Some(state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})?))
    }

    /// Its files, by what else of the table may hold their keys (`Files`).
    fn files(&self) -> &Files {
        self.files.get_or_init(|| {
            let of = &self.of;
            let fields = || of.key.iter().map(|&c| (c, of.schema.field(c)));
            if let ([_] | [], None) = (&of.generations[..], &of.log) {
                return Files { alone: of.generations.concat(), biggest: vec![], others: vec![] };
            }
            let ends: Vec<Vec<Option<(i64, i64)>>> = of.generations.iter().map(|g| g.iter().map(|f| of.ends(std::slice::from_ref(f)))).map(Iterator::collect).collect();
            // (a file that doesn't say may hold any key; one that says all but a range holds NULLs alone)
            let known = of.generations.iter().flatten().zip(ends.iter().flatten()).all(|(f, ends)| ends.is_some() || fields().all(|(c, field)| tells(f, c, field)));
            let all = Spans::of(ends.iter().flatten().flatten().copied());
            let (mut alone, mut met) = (vec![], vec![]);
            for (files, ends) in of.generations.iter().zip(&ends) {
                let own = Spans::of(ends.iter().flatten().copied());
                let apart = |f: &DataFile, ends: &Option<(i64, i64)>| {
                    let nulls = f.nulls.as_ref().is_none_or(|n| fields().any(|(_, field)| n.contains(field.name())));
                    known && !nulls && ends.is_some_and(|e| all.met_by(e) == own.met_by(e) && !of.log.as_ref().is_some_and(|log| log.keys.any_between(Some(e))))
                };
                let (free, held): (Vec<_>, Vec<_>) = files.iter().zip(ends).partition(|(f, ends)| apart(f, ends));
                alone.extend(free.into_iter().map(|(f, _)| f.clone()));
                met.push(held.into_iter().map(|(f, _)| f.clone()).collect::<Vec<_>>());
            }
            let biggest = (0..met.len()).max_by_key(|i| met[*i].iter().map(|f| f.rows).sum::<u64>()).map(|i| std::mem::take(&mut met[i])).unwrap_or_default();
            Files { alone, biggest, others: met.concat() }
        })
    }

    /// What the two scans of the biggest generation are told: the keys that the log and the other files have, of those `filters` (on
    /// the key alone) keep.
    async fn shared(&self, state: &dyn Session, filters: &[Expr]) -> Ran<Vec<Option<Arc<LeftOut>>>> {
        let said = format!("{filters:?}");
        if let Some(known) = self.of.told(&said) {
            return Ok(known);
        }
        let mut keys: Vec<KeysOf> = self.of.log.iter().map(|log| KeysOf::Known(log.keys.clone())).collect();
        let others = &self.files().others;
        if !others.is_empty() {
            keys.push(KeysRead::of(self.of.files(others).scan(state, Some(&self.of.key), filters, None).await?));
        }
        let of = |takes| Some(Arc::new(LeftOut::of(keys.clone()).taking(takes)));
        Ok(self.of.tells(said, vec![of(Takes::Apart), of(Takes::Theirs)]))
    }

    /// The log's rows, of the columns `read`: those that none of `markers` takes back.
    fn logged(&self, read: &[usize], on_key: &[Expr], markers: Option<&Arc<Markers>>, key: &[usize]) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let (Some(log), Some(markers)) = (&self.of.log, markers) else { return self.of.logged(read, on_key) };
        let place = log.rows[0].schema().index_of("_ord")?;
        let Some(rows) = self.of.logged(&[read, &[self.width, place]].concat(), on_key)? else { return Ok(None) };
        let past = (markers.clone(), key.to_vec(), Place::Said(read.len() + 1));
        Ok(Some(Arc::new(NewestExec::new(rows, Arc::new(Standing { marker: Some(read.len()), past: Some(past) }), read.len())?)))
    }

    /// The first `keep` columns of `parts`, whose columns `key` are the table's, combined by them.
    fn added_up(&self, parts: Vec<Arc<dyn ExecutionPlan>>, key: &[usize], keep: usize, many: bool) -> Result<Arc<dyn ExecutionPlan>> {
        let rows = UnionExec::try_new(parts)?;
        let schema = rows.schema();
        let column = |i: usize| Arc::new(Column::new(schema.field(i).name(), i)) as Arc<dyn PhysicalExpr>;
        let by = PhysicalGroupBy::new_single(key.iter().map(|&c| (column(c), schema.field(c).name().clone())).collect());
        let mut sums = vec![];
        for (i, f) in schema.fields().iter().enumerate().filter(|(i, _)| !key.contains(i)) {
            let function = self.by.get(f.name()).context("a merge table's column says how it is combined")?.clone();
            sums.push(Arc::new(AggregateExprBuilder::new(function, vec![column(i)]).schema(schema.clone()).alias(f.name()).build()?));
        }
        let step = |mode, by, rows| AggregateExec::try_new(mode, by, sums.clone(), vec![None; sums.len()], rows, schema.clone()).map(Arc::new);
        let whole: Arc<dyn ExecutionPlan> = match many {
            true => {
                let part = step(AggregateMode::Partial, by, rows)?;
                step(AggregateMode::FinalPartitioned, part.group_expr().as_final(), part)?
            }
            false => step(AggregateMode::Single, by, Arc::new(CoalescePartitionsExec::new(rows)))?,
        };
        // (the key first, then the rest in their order; a DECIMAL's sum is wider than the table keeps it: `finish::merged`)
        let given = whole.schema();
        let picks = schema.fields()[..keep].iter().enumerate().map(|(i, f)| {
            let at = key.iter().position(|c| *c == i).unwrap_or_else(|| i + key.iter().filter(|c| **c > i).count());
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(given.field(at).name(), at));
            let expr = if given.field(at).data_type() == f.data_type() { expr } else { Arc::new(CastExpr::new(expr, f.data_type().clone(), None)) };
            ProjectionExpr { expr, alias: f.name().clone() }
        });
        Ok(Arc::new(ProjectionExec::try_new(picks.collect::<Vec<_>>(), whole)?))
    }
}

/// Those of `rows` that `filters` keep, before they are combined.
fn only(state: &dyn Session, rows: Arc<dyn ExecutionPlan>, filters: &[Expr]) -> Ran<Arc<dyn ExecutionPlan>> {
    let schema = DFSchema::try_from(rows.schema())?;
    let filters = filters.iter().map(|f| state.create_physical_expr(f.clone(), &schema)).collect::<Ran<Vec<_>>>()?;
    // (they are asked again above: one that may fail there alone, of the groups that are)
    let sure = conjunction_opt(filters.into_iter().filter(|f| !crate::undecided::may_fail(f, schema.as_arrow())));
    Ok(match sure {
        Some(filter) => Arc::new(FilterExec::try_new(filter, rows)?),
        None => rows,
    })
}

#[async_trait::async_trait]
impl TableProvider for Combined {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Ran<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]) // (they choose files and batches; rows are filtered above)
    }

    /// How big it is, about: every partial row.
    fn statistics(&self) -> Option<Statistics> {
        let mut stats = self.of.statistics()?;
        stats.column_statistics.truncate(self.width);
        // (a partial row's sums say nothing of a group's)
        let partial = stats.column_statistics.iter_mut().enumerate().filter(|(i, _)| !self.of.key.contains(i));
        partial.for_each(|(_, c)| *c = ColumnStatistics::new_unknown());
        // (a generation holds a key once)
        let keys = self.of.generations.iter().map(|g| g.iter().map(|f| f.rows).sum::<u64>() as usize).max();
        if let [key] = self.of.key[..] {
            stats.column_statistics[key].distinct_count = keys.map_or(Precision::Absent, Precision::Inexact);
        }
        Some(stats)
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], _: Option<usize>) -> Ran<Arc<dyn ExecutionPlan>> {
        let (of, keep) = (&self.of, projection.map_or(self.width, Vec::len));
        let (asked, files) = (projection.cloned().unwrap_or_else(|| (0..keep).collect()), self.files());
        // (the key too, where any rows are told by it)
        let (with_key, key) = of.with_key(&asked);
        let read = if files.biggest.is_empty() && of.log.is_none() { asked } else { with_key };
        // (a partial row is no answer: only a filter on the key says which to read)
        let on_key = of.on_key(filters);
        let markers = if files.biggest.is_empty() && of.log.is_none() { None } else { self.markers(state, &on_key).await? };
        let mut parts = vec![];
        for part in self.read(state, &files.alone, &read, filters, false).await? {
            parts.push(alone(self.standing(part, keep, None, &key)?, keep)?);
        }
        let mut shared = vec![];
        for part in self.read(state, &files.others, &read, &on_key, markers.is_some()).await? {
            shared.push(self.standing(part, read.len(), markers.as_ref(), &key)?);
        }
        shared.extend(self.logged(&read, &on_key, markers.as_ref(), &key).map_err(|e| DataFusionError::External(e.into()))?);
        let biggest = self.read(state, &files.biggest, &read, &on_key, markers.is_some()).await?;
        // (read are the rows of the batches the filters on the key can't leave out, and combined those they keep: of a file in no order
        // that is told by the values alone)
        let rows = |scan: &Arc<dyn ExecutionPlan>| crate::optimize::rows(scan).unwrap_or(MANY);
        let (others, most) = (shared.iter().map(rows).sum::<usize>(), biggest.iter().map(|p| rows(&p.scan)).sum::<usize>());
        let share = self.statistics().filter(|_| !on_key.is_empty()).map_or(1.0, |all| crate::optimize::filters_keep(&on_key, &self.schema, &all));
        let kept = most.min((files.biggest.iter().map(|f| f.rows).sum::<u64>() as f64 * share) as usize);
        // (where the others are more than half as many as the biggest's, combining all is sooner done too)
        let held = || !crate::frugal::is_on(state.config_options()) && biggest.iter().all(|p| crate::hot::holds(&p.scan));
        let apart = match kept >= MANY && others <= kept / 2 && held() {
            false => None,
            true => {
                let told = self.shared(state, &on_key).await?;
                let leaving = |out: &Option<Arc<LeftOut>>| biggest.iter().map(|p| Some(Part { scan: crate::hot::leaving(&p.scan, &key, out.as_ref()?)?, ..*p })).collect::<Option<Vec<_>>>();
                leaving(&told[0]).zip(leaving(&told[1]))
            }
        };
        let (theirs, combined) = match apart {
            Some((answers, theirs)) => {
                for part in answers {
                    parts.push(self.standing(part, keep, None, &key)?);
                }
                (theirs, others)
            }
            None => (biggest, others + kept),
        };
        for part in theirs {
            shared.push(self.standing(part, read.len(), markers.as_ref(), &key)?);
        }
        let partitions = state.config().target_partitions().max(1);
        let mut parts = crate::hot::together(parts, keep, partitions)?;
        if !shared.is_empty() {
            let shared = crate::hot::together(shared, read.len(), if others + most >= MANY { partitions } else { 1 })?;
            let shared = shared.into_iter().map(|rows| only(state, rows, &on_key)).collect::<Ran<_>>()?;
            parts.push(self.added_up(shared, &key, keep, combined >= MANY && partitions > 1).map_err(|e| DataFusionError::External(e.into()))?);
        }
        Ok(match parts.is_empty() {
            true => Arc::new(EmptyExec::new(Arc::new(self.schema.project(&read[..keep])?))),
            false => UnionExec::try_new(parts)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How many ranges a range meets, told by two looks, is what looking at each says: ends that touch meet, one value is a range.
    #[test]
    fn a_range_meets_the_ranges_it_meets() {
        let mut next = 7u64;
        let mut some = |n: i64| {
            next = next.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (next >> 33) as i64 % n
        };
        for n in 0..40 {
            let ranges: Vec<(i64, i64)> = (0..n).map(|_| (some(60), some(9))).map(|(from, long)| (from, from + long)).collect();
            let spans = Spans::of(ranges.iter().copied());
            for from in -2..72 {
                for to in from..from + 12 {
                    assert_eq!(spans.met_by((from, to)), ranges.iter().filter(|(a, b)| *a <= to && from <= *b).count(), "{from}..{to} of {ranges:?}");
                }
            }
        }
    }
}
