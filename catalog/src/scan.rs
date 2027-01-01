//! Other engines' tables, read natively (ADR-026): a Delta or Iceberg table's data files as one
//! scan by DataFusion's Parquet reader, each file with the rows its deletes leave (Delta's
//! deletion vectors, Iceberg's position deletes and deletion vectors) as a row selection, so the
//! reader never decodes a deleted row; filters reach row groups and pages as for any Parquet.
//! In the core, so a page reads with it too.
use pondra_base::sorts::Sorts;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::sync::Arc;

fn is_zero(n: &u64) -> bool { *n == 0 }

/// What reading one of another engine's files takes besides the file itself.
#[derive(serde::Serialize, serde::Deserialize, Clone, Default, Debug)]
pub struct Outside {
    /// Its partition values (Delta's): column (by the name in the files) -> value as text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<(String, Option<String>)>,
    /// The rows deleted from it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deletes: Vec<Delete>,
    /// Its rows, deleted ones too (a row selection covers them all), if its table says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// Its data sequence number (Iceberg's: equality deletes apply to files older than them).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    /// Its first row's `_row_id` (Iceberg v3's `first_row_id`): a row that stores none has this plus its place in the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_row: Option<i64>,
    /// Its rows are a guess from its size (its table's log doesn't count them): an estimate for the planner, never an answer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub guessed: bool,
    /// A CSV file's own columns, in its order, when they aren't the table's (files of one folder with other headers): what its
    /// reader is given (`ext_names::read_files`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// The values of its partition for columns it may not hold (Iceberg's, partitioned by the column itself: a file brought
    /// from a Hive table lacks it): the column's field id -> every row's value, in Iceberg's single-value form.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub constants: Vec<(i64, crate::bounds::Bound)>,
}

/// How another engine's table matches its files' columns to its own (Iceberg: by field id).
#[derive(serde::Serialize, serde::Deserialize, Clone, Default, Debug)]
pub struct Table {
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub field_ids: std::collections::BTreeMap<String, i64>, // column -> its field id
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_mapping: Option<String>, // files written without ids: which names are which ids (JSON)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lineage: bool, // its rows have Iceberg v3's row lineage (`LINEAGE_IDS`), which a query that names it reads
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub nested_ids: std::collections::BTreeMap<String, Vec<i64>>, // a struct, list or map column -> its nested fields' ids (`nested_fields`' order)
}

/// A field's Parquet field id, as Iceberg's writers mark it (`PARQUET:field_id`).
pub fn field_id(f: &Field) -> Option<i64> { f.metadata().get("PARQUET:field_id").and_then(|i| i.parse().ok()) }

/// Each field nested in `t`, in one order: a struct's fields, a list's element, a map's key and value, each before the
/// fields nested in it. A column's nested field ids are kept in this order (`Table::nested_ids`), which its type's text
/// can't hold (`answer::type_name`).
pub fn nested_fields<'a>(t: &'a DataType, out: &mut Vec<&'a Field>) {
    let children: Vec<&'a Field> = match t {
        DataType::Struct(fs) => fs.iter().map(|f| f.as_ref()).collect(),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => vec![f.as_ref()],
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) => kv.iter().map(|f| f.as_ref()).collect(),
            _ => vec![],
        },
        _ => vec![],
    };
    for c in children {
        out.push(c);
        nested_fields(c.data_type(), out);
    }
}

/// `table`'s type with each field nested in it named as `file`'s field of the same id (`ids`, `nested_fields`' order) names
/// it, and one `file` lacks named as none of `file`'s is (read as NULL): DataFusion's cast takes a struct's fields by name,
/// so a nested field renamed since a file was written read as NULL, and one dropped and added again under its old name
/// read the old one's values (12-21 audit L9). A file's field without an id is named as the name mapping (`names`, by id)
/// says, or as the table names it where there is none. A list of any kind is matched as a list (pyiceberg writes a `LargeList`).
fn as_file(table: &DataType, ids: &mut std::slice::Iter<'_, i64>, file: &DataType, names: &std::collections::HashMap<i64, Vec<String>>) -> DataType {
    let skip = |t: &DataType, ids: &mut std::slice::Iter<'_, i64>| {
        let mut all = vec![];
        nested_fields(t, &mut all);
        all.iter().for_each(|_| _ = ids.next()); // (the ids of the fields nested in it, which nothing here matches)
    };
    let field = |t: &Field, name: &str, of: DataType| Arc::new(Field::new(name, of, t.is_nullable()).with_metadata(t.metadata().clone()));
    match (table, file) {
        (DataType::Struct(ts), DataType::Struct(fs)) => DataType::Struct(ts.iter().map(|t| {
            let theirs = ids.next().and_then(|id| fs.iter().find(|f| match field_id(f) {
                Some(i) => i == *id,
                None if names.is_empty() => f.name() == t.name(),
                None => names.get(id).is_some_and(|n| n.contains(f.name())), // (a field no mapping names is in no file without ids, as a column is: `ById`)
            }));
            match theirs {
                Some(f) => field(t, f.name(), as_file(t.data_type(), ids, f.data_type(), names)),
                None => {
                    skip(t.data_type(), ids);
                    field(t, &format!("\u{1}missing:{}", t.name()), t.data_type().clone())
                }
            }
        }).collect()),
        (DataType::List(t), f) if item(f).is_some() => DataType::List({ ids.next(); field(t, t.name(), as_file(t.data_type(), ids, item(f).map_or(f, |i| i.data_type()), names)) }),
        (DataType::Map(t, sorted), DataType::Map(f, _)) => match (t.data_type(), f.data_type()) {
            (DataType::Struct(tkv), DataType::Struct(fkv)) if tkv.len() == 2 && fkv.len() == 2 => {
                let kv = tkv.iter().zip(fkv.iter()).map(|(t, f)| { ids.next(); field(t, t.name(), as_file(t.data_type(), ids, f.data_type(), names)) }).collect();
                DataType::Map(field(t, t.name(), DataType::Struct(kv)), *sorted)
            }
            _ => {
                skip(table, ids);
                table.clone()
            }
        },
        _ => {
            skip(table, ids);
            table.clone()
        }
    }
}

/// A list's item, of any kind of list a file may hold (pyiceberg writes a `LargeList`).
fn item(t: &DataType) -> Option<&FieldRef> {
    match t { DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) | DataType::LargeListView(f) => Some(f), _ => None }
}

/// Whether DataFusion's cast of a file's `file` to `table`, whose names it has, would still take a struct's fields by their
/// places: one in a map, or in a list of another kind.
fn by_place(file: &DataType, table: &DataType) -> bool {
    match (file, table) {
        (DataType::Struct(fs), DataType::Struct(ts)) => ts.iter().any(|t| fs.iter().any(|f| f.name() == t.name() && by_place(f.data_type(), t.data_type()))),
        (DataType::List(f), DataType::List(t)) => by_place(f.data_type(), t.data_type()),
        _ => pondra_base::nested::holds(table, &|t| matches!(t, DataType::Struct(_))),
    }
}

/// `a`, a column as its file holds it, as `to`, the table's type: each struct's fields by the names `named` (`as_file`'s type) says
/// the file gives them, NULL where it has none; a map's key and value by their places; any kind of list as the table's.
fn conformed(a: &ArrayRef, named: &DataType, to: &DataType) -> datafusion::error::Result<ArrayRef> {
    use datafusion::arrow::{array::{new_null_array, Array, AsArray, StructArray}, compute::cast_with_options};
    use datafusion::common::format::DEFAULT_CAST_OPTIONS;
    if let (Some(own), DataType::List(n), DataType::List(_)) = (item(a.data_type()), named, to) {
        let a = cast_with_options(a, &DataType::List(own.clone()), &DEFAULT_CAST_OPTIONS)?; // (its items as they are)
        return pondra_base::nested::rebuilt(&a, to, &|c, t| conformed(c, n.data_type(), t));
    }
    match (a.data_type(), named, to) {
        (DataType::Struct(_), DataType::Struct(names), DataType::Struct(fields)) => {
            let s = a.as_struct();
            let columns = names.iter().zip(fields).map(|(n, f)| match s.column_by_name(n.name()) {
                Some(c) => conformed(c, n.data_type(), f.data_type()),
                None => Ok(new_null_array(f.data_type(), s.len())),
            }).collect::<datafusion::error::Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(fields.clone(), columns, s.nulls().cloned(), s.len())?))
        }
        (DataType::Map(..), DataType::Map(n, _), DataType::Map(..)) => pondra_base::nested::rebuilt(a, to, &|entries, to| {
            let (DataType::Struct(names), DataType::Struct(fields)) = (n.data_type(), to) else { return Ok(entries.clone()) };
            let e = entries.as_struct();
            let columns = e.columns().iter().zip(names.iter().zip(fields)).map(|(c, (n, f))| conformed(c, n.data_type(), f.data_type())).collect::<datafusion::error::Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(fields.clone(), columns, e.nulls().cloned(), e.len())?) as ArrayRef)
        }),
        (own, ..) if own == to => Ok(a.clone()),
        _ => Ok(cast_with_options(a, to, &DEFAULT_CAST_OPTIONS)?),
    }
}

/// The field ids of Iceberg v3's row lineage columns (`text::LINEAGE`'s, in its order), which the spec reserves: a column
/// a table's `field_ids` give one of is read as the spec says (`read`).
pub const LINEAGE_IDS: [i64; 2] = [2147483540, 2147483539];

/// `meta` with Iceberg v3's row lineage columns (`text::LINEAGE`, by the field ids the spec reserves for them), for a
/// statement that names one (`mentioned::lineage`): a v3 table's rows read with theirs (`read`), its `*` without them
/// (`sys::hide`). A table of an older version (`Table::lineage`, from its metadata: `read_iceberg::resolve_metadata`), or
/// a column of its own by that name, as it is.
#[cfg(feature = "lake")]
pub fn with_lineage(meta: Arc<crate::store::TableMeta>) -> Arc<crate::store::TableMeta> {
    let Some(t) = meta.outside.as_ref().filter(|t| t.lineage) else { return meta };
    let added: Vec<(&str, i64)> = crate::text::LINEAGE.into_iter().zip(LINEAGE_IDS).filter(|(n, _)| !t.field_ids.contains_key(*n)).collect();
    if added.is_empty() {
        return meta;
    }
    let mut m = (*meta).clone();
    m.append_columns(added.iter().map(|(n, _)| (n.to_string(), "Int64".to_string())));
    m.outside.as_mut().expect("its table").field_ids.extend(added.iter().map(|(n, id)| (n.to_string(), *id)));
    Arc::new(m)
}

/// Rows deleted from a file, by position or (Iceberg's equality deletes) by value.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum Delete {
    /// A deletion vector in a file: Delta's (at `offset`: its size, the bitmap, a checksum).
    Vector { path: String, offset: u64, size: u64 },
    /// A deletion vector in the log itself (Delta's, Z85).
    Inline { z85: String, size: u64 },
    /// Iceberg's deletion vector: a Puffin file's blob (at `offset`, `size` bytes).
    Blob { path: String, offset: u64, size: u64 },
    /// An Iceberg position-delete file: its rows naming this file (`file`, as they name it) are
    /// the positions. (Its own rows and bytes, for publishing it: a lake's own files' deletes.)
    Positions {
        path: String,
        file: String,
        #[serde(default, skip_serializing_if = "is_zero")]
        rows: u64,
        #[serde(default, skip_serializing_if = "is_zero")]
        bytes: u64,
    },
    /// An Iceberg equality-delete file (data sequence number `seq`): a row equal to one of its
    /// rows in these columns is deleted (NULL equal to NULL), in the files of its partition `part`, or of every one.
    Equality {
        path: String,
        columns: Vec<String>,
        seq: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        part: Option<String>, // the partition it is for (its spec and values, as text: only compared); None: every one
    },
}

/// A file's place as a URL: a path on this machine first, as `ListingTableUrl::parse` does
/// (`Url::parse` would take Windows' `C:\…` for a URL of scheme `c`), then `s3://…` and the like.
pub(crate) fn url_of(path: &str) -> Result<url::Url> {
    if std::path::Path::new(path).is_absolute() {
        return file_url(path).with_context(|| format!("{path}: not a path"));
    }
    Ok(url::Url::parse(path)?)
}

/// A listed file's URL (`Found::full`, a `DataFile`'s path) as text that parses back to the same file: in its path, what a URL
/// decodes (`%`), ends at (`?`, `#`), turns into `/` (`\`) or a reader takes for a glob (`*`, `[`) is escaped. A path with no
/// scheme is a filesystem path, which `ListingTableUrl::parse` reads as it is, so it is returned as it is.
pub fn as_url(full: &str) -> String {
    let Some(i) = full.find("://") else { return full.to_string() };
    let at = full[i + 3..].find('/').map_or(full.len(), |j| i + 3 + j); // (the address before it stays: `[::1]`)
    let mut out = full[..at].to_string();
    for c in full[at..].chars() {
        match c {
            '%' | '?' | '#' | '\\' | '*' | '[' => out.push_str(&format!("%{:02X}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// A file's address (`Lake::full`, a `DataFile`'s path) as DataFusion lists it: by its name as it is (`as_url`).
pub fn listed(full: &str) -> datafusion::error::Result<datafusion::datasource::listing::ListingTableUrl> {
    datafusion::datasource::listing::ListingTableUrl::parse(as_url(full))
}

/// A path on this machine as a `file://` URL, if it is one: the platform's folders say (`Buckets::file_url`). None where it
/// has none (a page in a browser: its files are `mem://` and the web's).
fn file_url(path: &str) -> Option<url::Url> {
    crate::buckets::get().file_url?(path)
}

/// Whether `own` may plan a file: its entry keeps every variable-width column's size. One written before entries kept them
/// is planned from its footer (`Metrics::footers_planned`): without them a plan would size its text by its rows alone, and
/// pick other sides for its joins.
pub fn sized(f: &crate::data_file::DataFile, schema: &Schema) -> bool {
    schema.fields().iter().all(|c| c.data_type().primitive_width().is_some() || f.sizes.contains_key(c.name()))
}

/// `files` by the bucket each is in, in the order each is first met: a scan reads one store, and a branch's table can hold
/// files of its base's bucket and of its own (ADR-047). One group, without looking further, where no file names another lake.
pub fn by_store<'a>(full: impl Fn(&str) -> String, files: &[&'a crate::data_file::DataFile]) -> Vec<Vec<&'a crate::data_file::DataFile>> {
    let away = |p: &str| p.contains("://") || crate::store::base_path(p).is_some();
    if files.is_empty() || !files.iter().any(|f| away(&f.path)) {
        return if files.is_empty() { vec![] } else { vec![files.to_vec()] };
    }
    let mut out: Vec<(String, Vec<&crate::data_file::DataFile>)> = vec![];
    for f in files {
        let at = full(&f.path);
        let store = at.split_once("://").map_or(String::new(), |(scheme, rest)| format!("{scheme}://{}", rest.split('/').next().unwrap_or_default()));
        match out.iter_mut().find(|(s, _)| *s == store) {
            Some((_, group)) => group.push(f),
            None => out.push((store, vec![f])),
        }
    }
    out.into_iter().map(|(_, group)| group).collect()
}

/// A lake's own files with nothing to leave out (no deletes, no lineage to add), as one scan planned from their entries
/// alone: each file's size, rows and ranges are the catalog's, so planning reads no footer (step 5 piece 14b). `full`: a
/// file's place (`Lake::full`). Its ranges are exact (the writer's own, `bounds::kept`, or a footer's that says so:
/// `manifest::from_footer`), so an aggregate the statistics answer (`max(x)`, `count(*)`) is answered from them, as it
/// was from the footers; but a float's, which leaves NaN out, isn't.
pub fn own(full: impl Fn(&str) -> String, files: &[&crate::data_file::DataFile], schema: &SchemaRef) -> Result<Files> {
    use datafusion::common::stats::Precision::{Absent, Exact, Inexact};
    let first = full(&files.first().context("no files")?.path);
    let url = url_of(&first)?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let files = files.iter().map(|f| {
        let mut stats = statistics(f, f.rows, true, 0, true, schema);
        // (sizes as a footer gives them: a fixed-width column's its rows times its width, another's its bytes before
        // compression; and no total, which is the file's compressed size here and would be taken for any projection of it:
        // joins pick their sides by it)
        stats.total_byte_size = Absent;
        for (c, field) in stats.column_statistics.iter_mut().zip(schema.fields()) {
            c.byte_size = match field.data_type().primitive_width() {
                Some(w) => Exact(w * f.rows as usize),
                None => f.sizes.get(field.name()).map_or(Absent, |b| Inexact(*b as usize)),
            };
            if !field.data_type().is_floating() {
                (c.min_value, c.max_value) = (exact(&c.min_value), exact(&c.max_value));
            }
        }
        fn exact(v: &datafusion::common::stats::Precision<datafusion::common::ScalarValue>) -> datafusion::common::stats::Precision<datafusion::common::ScalarValue> {
            match v { Inexact(x) => Exact(x.clone()), v => v.clone() }
        }
        Ok(File { key: key_of(&full(&f.path), &url)?, size: f.bytes, rows: f.rows, partition: vec![], deleted: None, range: None, only: None, bytes: None, stats: Arc::new(stats), modified: None, format: crate::file_formats::of(f)?, groups: f.split_offsets.clone(), words: f.words.clone() })
    }).collect::<Result<Vec<_>>>()?;
    Ok(Files { store, file_schema: schema.clone(), partition: vec![], files, adapter: None, row: None })
}

/// Another engine's files (`files`, of one table) read as `schema` says: its columns in its
/// order, matched by field id where `table` gives them, partition values from each file's place,
/// deleted rows left out.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn read<'a>(ctx: &'a datafusion::prelude::SessionContext, files: &'a [&'a crate::data_file::DataFile], schema: &'a SchemaRef, table: Option<&'a Table>) -> futures::future::BoxFuture<'a, Result<datafusion::prelude::DataFrame>> {
    Box::pin(read_body(ctx, files, schema, table))
}

/// `read`'s body, as its box polls it.
async fn read_body(ctx: &datafusion::prelude::SessionContext, files: &[&crate::data_file::DataFile], schema: &SchemaRef, table: Option<&Table>) -> Result<datafusion::prelude::DataFrame> {
    use datafusion::prelude::{cast, coalesce, ident, when};
    let url = url_of(&files.first().context("no files")?.path)?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let lists: Vec<Vec<Delete>> = files.iter().map(|f| f.outside.as_ref().map(|o| o.deletes.clone()).unwrap_or_default()).collect();
    let mut left = vec![];
    for (f, gone) in files.iter().zip(gone(ctx, &lists).await?) {
        let counted = match gone.is_some() && f.outside.as_ref().is_none_or(|o| o.rows.is_none()) {
            true => Some(footer_rows(ctx, &store, &key_of(&f.path, &url)?, f.bytes).await?),
            false => None,
        };
        left.push((gone, counted));
    }
    let cuts = ctx.state_ref().read().config().get_extension::<Ranges>(); // (a spread query's member: its splits, `query::Pruned`)
    let df = ctx.read_table(Arc::new(laid(files, schema, table, left, cuts.as_deref())?))?;
    let df = if by_value(files) { without_equal(ctx, df, files, table).await? } else { df };
    let columns = schema.fields().iter().map(|f| {
        let read = match lineage(f, table) {
            // (NULL in a file whose table gave its rows no ids, whatever its columns say)
            Some(i) => when(ident(FIRST).is_not_null(), coalesce(vec![ident(f.name()), if i == 0 { ident(FIRST) + ident(ROW) } else { ident(SEQ) }])).end()?,
            None => ident(f.name()),
        };
        Ok(cast(read, f.data_type().clone()).alias(f.name()))
    }).collect::<Result<Vec<_>>>()?;
    Ok(df.select(columns)?)
}

/// `read`'s files as a table that a plan scans itself, with no query of their own; None: their rows take more than a scan
/// (deleted rows, row ids), or its columns go by their ids, which the scan's then carry and `schema`'s don't (Iceberg's). The scan
/// has `schema`'s columns, its partition's last.
pub fn plain(files: &[&crate::data_file::DataFile], schema: &SchemaRef, table: Option<&Table>, cuts: Option<&Ranges>) -> Result<Option<Files>> {
    let deletes = files.iter().any(|f| f.outside.as_ref().is_some_and(|o| !o.deletes.is_empty()));
    if deletes || table.is_some_and(|t| schema.fields().iter().any(|f| t.field_ids.contains_key(f.name()))) {
        return Ok(None);
    }
    laid(files, schema, table, vec![(None, None); files.len()], cuts).map(Some)
}

/// Do rows deleted by their values apply to `files`?
fn by_value(files: &[&crate::data_file::DataFile]) -> bool { files.iter().any(|f| f.outside.iter().flat_map(|o| o.deletes.iter()).any(|d| matches!(d, Delete::Equality { .. }))) }

/// Which of Iceberg v3's row lineage columns (`LINEAGE_IDS`) `f` is: a row's `_row_id` as stored, or where it
/// stores none its file's first id plus its place there; its last update's sequence number as stored, or its file's. A
/// file with no first id (from before the table was v3) has neither.
fn lineage(f: &Field, table: Option<&Table>) -> Option<usize> { table?.field_ids.get(f.name()).and_then(|id| LINEAGE_IDS.iter().position(|l| l == id)) }

/// `files` as a scan of them: `left` is each one's deleted rows, and its count of rows where neither its entry nor its table has one.
fn laid(files: &[&crate::data_file::DataFile], schema: &SchemaRef, table: Option<&Table>, left: Vec<(Option<Arc<Vec<u64>>>, Option<u64>)>, cuts: Option<&Ranges>) -> Result<Files> {
    let first = files.first().context("no files")?;
    let url = url_of(&first.path)?;
    let store = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let partition: Vec<String> = first.outside.as_ref().map(|o| o.values.iter().map(|(k, _)| k.clone()).collect()).unwrap_or_default();
    let field = |n: &str| schema.field_with_name(n).cloned().map(Arc::new).with_context(|| format!("no column {n} ({})", names(schema)));
    let ids = table.map(|t| t.field_ids.clone()).unwrap_or_default();
    let with_id = |f: &FieldRef| match ids.get(f.name()) {
        Some(id) => Arc::new(f.as_ref().clone().with_metadata([("PARQUET:field_id".to_string(), id.to_string())].into())),
        None => f.clone(),
    };
    let file_schema = Arc::new(Schema::new(schema.fields().iter().filter(|f| !partition.contains(f.name())).map(with_id).collect::<Vec<_>>()));
    let mut partition_fields = partition.iter().map(|p| field(p)).collect::<Result<Vec<_>>>()?;
    let equality = by_value(files);
    let parted = equality && files.iter().any(|f| part_of(f).is_some());
    let lineaged = schema.fields().iter().any(|f| lineage(f, table).is_some());
    if equality || lineaged {
        partition_fields.push(crate::scan::field(SEQ, DataType::Int64)); // (each file's data sequence number)
    }
    if lineaged {
        partition_fields.push(crate::scan::field(FIRST, DataType::Int64));
    }
    if parted {
        partition_fields.push(crate::scan::field(PART, DataType::Utf8));
    }
    let mut out = vec![];
    for (f, (gone, footer)) in files.iter().zip(left) {
        let key = key_of(&f.path, &url)?;
        let values = f.outside.as_ref().map(|o| o.values.clone()).unwrap_or_default();
        let mut partition = values.iter().zip(&partition_fields).map(|((_, v), p)| Ok(ScalarValue::Utf8(v.clone()).cast_to(p.data_type())?)).collect::<Result<Vec<_>>>()?;
        if equality || lineaged {
            partition.push(ScalarValue::Int64(Some(f.outside.as_ref().and_then(|o| o.seq).unwrap_or(0))));
        }
        if lineaged {
            partition.push(ScalarValue::Int64(f.outside.as_ref().and_then(|o| o.first_row)));
        }
        if parted {
            partition.push(ScalarValue::Utf8(Some(part_of(f).cloned().unwrap_or_default()))); // ("" never NULL: see `Files::plan`)
        }
        let (rows, counted) = match f.outside.as_ref().and_then(|o| o.rows).or(footer) {
            Some(n) => (n, true),
            None => (f.rows, !f.outside.as_ref().is_some_and(|o| o.guessed)),
        };
        if counted && rows <= gone.as_ref().map_or(0, |g| g.len()) as u64 {
            continue; // (it has no row left: its partition's value would count as a min and a max)
        }
        // (a column its partition gives and it may not hold: that value in every row, `Outside::constants`)
        let constants = f.outside.iter().flat_map(|o| &o.constants).filter_map(|(id, v)| Some((file_schema.fields().iter().position(|c| ids.get(c.name()) == Some(id))?, v))).map(|(i, v)| {
            let c = file_schema.field(i);
            Ok::<_, anyhow::Error>((i, constant(&v.0, c.data_type()).with_context(|| format!("{}: its partition's value of {} isn't a {}", f.path, c.name(), c.data_type()))?))
        }).collect::<Result<Vec<_>>>()?;
        if lineaged && !constants.is_empty() && f.outside.as_ref().is_some_and(|o| o.first_row.is_none()) {
            return Err(crate::codes::coded("0A000", format!("{}: its rows have no row ids yet, and a column only its partition gives: read it without _row_id", f.path)));
        }
        let stats = Arc::new(with_constants(statistics(f, rows, counted, gone.as_ref().map_or(0, |g| g.len()), table.is_none(), &file_schema), &constants));
        let whole = File { key, size: f.bytes, rows, partition, deleted: gone, range: None, only: None, bytes: None, stats, modified: f.modified, format: crate::file_formats::parquet(), groups: f.split_offsets.clone(), words: f.words.clone() };
        match cuts.and_then(|c| c.by.get(&f.path)) {
            // (a split of it: its share of the rows, and no count of them a statistic could answer for the whole file)
            Some(cut) => out.extend(cut.iter().map(|&(from, to)| File { bytes: Some((from, to)), stats: Arc::new(with_constants(share(&whole.stats, to - from, f.bytes), &constants)), ..whole.clone() })),
            None => out.push(whole),
        }
    }
    if let Some(c) = cuts {
        c.read.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let nested = table.map(|t| t.nested_ids.clone()).unwrap_or_default();
    let adapter = Some(Arc::new(ById { ids: ids.clone(), mapping: table.and_then(|t| t.name_mapping.as_deref()).map(name_mapping).unwrap_or_default(), nested }) as _); // (without ids too: a NULL struct's required field reads NULL, `loosened`)
    let row = lineaged.then(|| crate::file_formats::place(ROW));
    Ok(Files { store, file_schema, partition: partition_fields, files: out, adapter, row })
}

const SEQ: &str = "__pondra_seq";
// (Iceberg v3's row lineage: each file's first row id, each row's place in its file)
const FIRST: &str = "__pondra_first_row";
const ROW: &str = "__pondra_row";
const PART: &str = "__pondra_part"; // (an equality delete's partition, and each file's)

/// The partition the equality deletes of `f` that are for one partition name (`Delete::Equality::part`): `f`'s own.
fn part_of(f: &crate::data_file::DataFile) -> Option<&String> {
    f.outside.iter().flat_map(|o| o.deletes.iter()).find_map(|d| match d { Delete::Equality { part, .. } => part.as_ref(), _ => None })
}

/// `files` as `own` lists them from `of` (in its order), each file `cuts` names read by its byte ranges there instead of
/// whole (a spread query's share of a big file of the lake's own: `spmd::deal`), each range with its share of the file's
/// statistics, inexact: no answer is read from a range's (`share`).
pub fn cut(mut files: Files, of: &[&crate::data_file::DataFile], cuts: &std::collections::HashMap<String, Vec<(u64, u64)>>) -> Files {
    files.files = files.files.into_iter().zip(of).flat_map(|(file, f)| match cuts.get(&f.path) {
        Some(ranges) => ranges.iter().map(|&(from, to)| File { bytes: Some((from, to)), stats: Arc::new(share(&file.stats, to - from, f.bytes)), ..file.clone() }).collect(),
        None => vec![file],
    }).collect();
    files
}

/// On a file `Files` scans: a float column's range here, where it has one, was worked out from its rows (`manifest::Seen`),
/// so a NaN in it shows. A footer's leaves NaN out. And where the file's row groups start, if its entry says
/// (`DataFile::split_offsets`): what `morsels` can share out.
#[derive(Default)]
pub struct RangesOfRows {
    pub starts: Vec<u64>, // where its row groups start (`DataFile::split_offsets`)
    pub words: Vec<String>, // the columns whose word lists it carries (`DataFile::words`: `word_lists.rs` asks them)
}

/// `from..end` of a file cut where row groups of it start (`starts`, rising), each piece of `least` bytes or more but the last.
pub fn at_groups(starts: &[u64], from: u64, end: u64, least: u64) -> Vec<(u64, u64)> {
    let (mut from, mut pieces) = (from, vec![]);
    for &at in starts.iter().filter(|at| **at < end) {
        if at.saturating_sub(from) >= least {
            pieces.push((from, at));
            from = at;
        }
    }
    pieces.push((from, end));
    pieces
}

/// A member's splits of the files `read` lists (step 11.9: `table_formats::Split`), by each file's path: the byte ranges
/// it reads of each, the rest of the file another member's. In a scan's session, given by `query::Pruned`, which refuses
/// the plan when no `read` took them (`read`: another reader would read the files whole, each split on every member).
pub struct Ranges {
    pub by: std::collections::HashMap<String, Vec<(u64, u64)>>,
    pub read: std::sync::atomic::AtomicBool,
}

/// A file's statistics for `part` of its `of` bytes (a split): its rows and bytes that share, inexact, and its columns'
/// ranges as they are (a split's rows are among the file's).
fn share(s: &datafusion::common::Statistics, part: u64, of: u64) -> datafusion::common::Statistics {
    let scale = |n: &datafusion::common::stats::Precision<usize>| n.get_value().map_or(datafusion::common::stats::Precision::Absent, |n| datafusion::common::stats::Precision::Inexact((*n as u128 * part as u128 / of.max(1) as u128) as usize));
    let mut s = s.clone();
    (s.num_rows, s.total_byte_size) = (scale(&s.num_rows), scale(&s.total_byte_size));
    for c in s.column_statistics.iter_mut() {
        (c.null_count, c.byte_size) = (c.null_count.to_inexact(), c.byte_size.to_inexact());
        (c.min_value, c.max_value, c.sum_value, c.distinct_count) = (c.min_value.clone().to_inexact(), c.max_value.clone().to_inexact(), datafusion::common::stats::Precision::Absent, c.distinct_count.to_inexact());
    }
    s
}

/// `s` with each of `constants` (a column's place, its value) the one value of every row: DataFusion's Parquet reader then puts
/// it in the column's place, in what is read and in the filters, and never asks the file for it (`constant_columns_from_stats`).
fn with_constants(mut s: datafusion::common::Statistics, constants: &[(usize, ScalarValue)]) -> datafusion::common::Statistics {
    use datafusion::common::stats::Precision::Exact;
    for (i, v) in constants {
        s.column_statistics[*i] = datafusion::common::ColumnStatistics { null_count: Exact(0), min_value: Exact(v.clone()), max_value: Exact(v.clone()), ..datafusion::common::ColumnStatistics::new_unknown() };
    }
    s
}

/// `Outside::constants`' value for a column of type `t`: as a bound's, and the types that have none.
fn constant(b: &[u8], t: &DataType) -> Option<ScalarValue> {
    Some(match t {
        DataType::Binary => ScalarValue::Binary(Some(b.to_vec())),
        DataType::BinaryView => ScalarValue::BinaryView(Some(b.to_vec())),
        DataType::FixedSizeBinary(n) if b.len() == *n as usize => ScalarValue::FixedSizeBinary(*n, Some(b.to_vec())),
        DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond) => ScalarValue::Time64Microsecond(Some(i64::from_le_bytes(b.try_into().ok()?))),
        _ => crate::bounds::decode(b, t)?,
    })
}

/// What the planner knows of a file before reading it (the join order rests on it): its rows
/// and bytes and, for plain Parquet files, its columns' ranges from their footers, as the
/// statement listed them (bounds for pruning, never read as answers). Another engine's counts
/// come from its log only when the log gives them (`counted`); otherwise they are estimates.
pub(crate) fn statistics(f: &crate::data_file::DataFile, rows: u64, counted: bool, deleted: usize, plain: bool, schema: &Schema) -> datafusion::common::Statistics {
    use datafusion::common::stats::Precision::{Exact, Inexact};
    let mut s = datafusion::common::Statistics::new_unknown(schema);
    let n = rows.saturating_sub(deleted as u64) as usize;
    (s.num_rows, s.total_byte_size) = (if plain && counted { Exact(n) } else { Inexact(n) }, Inexact(f.bytes as usize));
    for (field, c) in schema.fields().iter().zip(s.column_statistics.iter_mut()).filter(|_| plain) {
        if let Some((lo, hi)) = crate::bounds::Ranged::range(f, field.name(), field.data_type()) {
            (c.min_value, c.max_value) = (Inexact(lo), Inexact(hi));
            // (no NULL in it, when its entry knows: a top-N's bound `x IS NULL OR x > b`, as `DESC` puts NULLs first,
            // then prunes the file by its range alone)
            if f.nulls.as_ref().is_some_and(|n| !n.iter().any(|c| c == field.name())) {
                c.null_count = Exact(0);
            }
        }
    }
    s
}

/// Rows left by Iceberg's equality deletes: a delete file's row removes the equal rows (NULL
/// equal to NULL) of the files older than it (a smaller data sequence number), and of its partition's (`Delete::Equality::part`).
async fn without_equal(ctx: &datafusion::prelude::SessionContext, mut df: datafusion::prelude::DataFrame, files: &[&crate::data_file::DataFile], table: Option<&Table>) -> Result<datafusion::prelude::DataFrame> {
    use datafusion::prelude::{col, lit};
    let mut by_columns: std::collections::BTreeMap<Vec<String>, Vec<(String, i64, String)>> = Default::default();
    for d in files.iter().flat_map(|f| f.outside.iter().flat_map(|o| o.deletes.iter())) {
        if let Delete::Equality { path, columns, seq, part } = d {
            let list = by_columns.entry(columns.clone()).or_default();
            if !list.iter().any(|(p, ..)| p == path) {
                list.push((path.clone(), *seq, part.clone().unwrap_or_default()));
            }
        }
    }
    let partitioned = by_columns.values().flatten().any(|(.., part)| !part.is_empty()); // (then each file has its partition's column)
    for (i, (columns, deletes)) in by_columns.into_iter().enumerate() {
        let mut gone: Option<datafusion::prelude::DataFrame> = None;
        let parted = deletes.iter().any(|(.., part)| !part.is_empty()); // (only a set with a partitioned delete asks the partition)
        for (path, seq, part) in deletes {
            let rows = ctx.read_parquet(as_url(&path), datafusion::prelude::ParquetReadOptions::default().skip_metadata(false)).await?; // (with its fields' ids)
            let mut wanted = vec![lit(seq).alias("__pondra_dseq")];
            if partitioned {
                wanted.push(lit(part).alias(PART));
            }
            for c in &columns {
                let theirs = named_in(rows.schema().as_arrow(), c, table).ok_or_else(|| crate::codes::coded("0A000", format!("{path}: an equality-delete file without its column {c}")))?;
                wanted.push(col(crate::text::quoted(&theirs)).alias(c.as_str()));
            }
            let rows = rows.select(wanted)?;
            gone = Some(match gone { Some(g) => g.union(rows)?, None => rows });
        }
        let (data, dels) = (format!("__pondra_d{i}"), format!("__pondra_e{i}"));
        let part = if parted { format!(" AND (e.{PART} = '' OR e.{PART} = d.{PART})") } else { String::new() }; // (a delete of no partition is every one's)
        let aux = datafusion::prelude::SessionContext::new_with_state(ctx.state());
        aux.register_table(data.as_str(), df.into_view())?;
        aux.register_table(dels.as_str(), gone.context("no deletes")?.into_view())?;
        let q = |c: &String| format!("\"{}\"", c.replace('"', "\"\""));
        let on = columns.iter().map(|c| format!("(e.{0} IS NOT DISTINCT FROM d.{0})", q(c))).collect::<Vec<_>>().join(" AND ");
        df = aux.sql(&format!("SELECT d.* FROM \"{data}\" d WHERE NOT EXISTS (SELECT 1 FROM \"{dels}\" e WHERE {on} AND d.{SEQ} < e.__pondra_dseq{part})")).await?;
    }
    Ok(df)
}

/// What a file of `file`'s fields names the table's column `c`: the field of its id, as `ById` finds it; its own name in a file
/// without ids. None: a file with ids, none of them its.
fn named_in(file: &Schema, c: &str, table: Option<&Table>) -> Option<String> {
    let Some((t, id)) = table.and_then(|t| Some((t, t.field_ids.get(c)?))) else { return Some(c.to_string()) };
    let mapping = t.name_mapping.as_deref().map(name_mapping).unwrap_or_default();
    let id_of = |f: &Field| field_id(f).or_else(|| mapping.columns.get(f.name()).copied());
    let theirs = file.fields().iter().find(|f| id_of(f) == Some(*id)).map(|f| f.name().clone());
    theirs.or_else(|| file.fields().iter().all(|f| id_of(f).is_none()).then(|| c.to_string()))
}

/// Columns matched by field id (Iceberg's rule: a renamed column is still itself; a column
/// dropped and added again under its old name is not): each file's columns are named as the table
/// names them before DataFusion's own matching by name, and so are the fields nested in them
/// (`nested`, `as_file`). Files written without ids go by the table's name mapping, or by name.
#[derive(Debug)]
pub(crate) struct ById {
    pub(crate) ids: std::collections::BTreeMap<String, i64>, // table column -> id
    pub(crate) mapping: Mapping, // what names the files without ids go by (`name_mapping`)
    pub(crate) nested: std::collections::BTreeMap<String, Vec<i64>>, // table column -> its nested fields' ids (`Table::nested_ids`)
}

impl datafusion::physical_expr_adapter::PhysicalExprAdapterFactory for ById {
    fn create(&self, logical: SchemaRef, physical: SchemaRef) -> datafusion::error::Result<Arc<dyn datafusion::physical_expr_adapter::PhysicalExprAdapter>> {
        use datafusion::physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
        use std::collections::HashMap;
        let id_of = |f: &Field| field_id(f).or_else(|| self.mapping.columns.get(f.name()).copied());
        let in_file: HashMap<i64, &str> = physical.fields().iter().filter_map(|f| Some((id_of(f)?, f.name().as_str()))).collect();
        let lost: std::collections::HashSet<String> = physical.fields().iter().filter(|f| whole_intervals(f.data_type()) != *f.data_type()).map(|f| f.name().clone()).collect();
        // The table's columns under the names this file gives their ids (a file with no ids at all: their own); one it
        // lacks, under a name the file can't have (read as NULL).
        let (mut renames, mut nested) = (HashMap::new(), HashMap::new());
        let fields: Vec<Field> = logical.fields().iter().map(|f| {
            let name = match self.ids.get(f.name()).filter(|_| !in_file.is_empty()).map(|id| in_file.get(id)) {
                Some(Some(n)) => n.to_string(),
                Some(None) if physical.field_with_name(f.name()).is_ok() => format!("\u{1}missing:{}", f.name()),
                _ => f.name().clone(), // (or not a column of the table's: a partition value, the row number)
            };
            if &name != f.name() {
                renames.insert(f.name().clone(), name.clone());
            }
            let of_table = f.as_ref().clone().with_name(&name);
            let Some(file) = f.data_type().is_nested().then(|| physical.field_with_name(&name).ok()).flatten() else { return of_table };
            // (its nested fields as the file names them, read under the table's names: `Nested`)
            let mut fields = vec![];
            nested_fields(f.data_type(), &mut fields);
            let named = match self.nested.get(f.name()).filter(|ids| ids.len() == fields.len()) {
                Some(ids) => as_file(f.data_type(), &mut ids.iter(), file.data_type(), &self.mapping.names),
                None => f.data_type().clone(),
            };
            let push = loosened(file.data_type(), file.is_nullable(), &named);
            if !push && &named == f.data_type() && (file.data_type() == &named || !by_place(file.data_type(), &named)) {
                return of_table;
            }
            nested.insert(name, Under { named, to: f.clone(), push });
            file.clone() // (`Nested` makes it the table's type: the inner adapter casts nothing of its own)
        }).collect();
        let inner = DefaultPhysicalExprAdapterFactory.create(Arc::new(Schema::new(fields)), physical.clone())?;
        Ok(match renames.is_empty() && nested.is_empty() && lost.is_empty() {
            true => inner,
            false => Arc::new(Renamed { renames, nested, lost, physical, inner }),
        })
    }
}

/// Whether a file's value of type `file` (NULL-able when `nullable`) has a struct that can be NULL with a field the file
/// requires and `table` (the table's type, under the file's names) makes optional, as Iceberg lets a table do: the
/// cast to the table's type keeps the values the file's reader left under the NULL structs, and nothing above can tell
/// (the table's type says they would be NULL), so the scan pushes the NULLs (`Nested`). A field the table still
/// requires is the engine's to clear (`struct_nulls`).
fn loosened(file: &DataType, nullable: bool, table: &DataType) -> bool {
    match (file, table) {
        (DataType::Struct(fs), DataType::Struct(ts)) => fs.iter().any(|f| {
            ts.iter().find(|t| t.name() == f.name()).is_some_and(|t| (nullable && !f.is_nullable() && t.is_nullable()) || loosened(f.data_type(), f.is_nullable(), t.data_type()))
        }),
        (DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _), DataType::List(t) | DataType::LargeList(t) | DataType::FixedSizeList(t, _)) => {
            loosened(f.data_type(), f.is_nullable(), t.data_type())
        }
        (DataType::Map(f, _), DataType::Map(t, _)) => loosened(f.data_type(), f.is_nullable(), t.data_type()),
        _ => false,
    }
}

/// `t` with a Parquet file's INTERVAL (`DayTime`, as its reader has it) as the INTERVAL it is.
pub fn whole_intervals(t: &DataType) -> DataType {
    use datafusion::arrow::datatypes::IntervalUnit;
    let item = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(whole_intervals(f.data_type())));
    match t {
        DataType::Interval(IntervalUnit::DayTime) => DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::List(f) => DataType::List(item(f)),
        DataType::LargeList(f) => DataType::LargeList(item(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(item(f), *n),
        DataType::Map(f, sorted) => DataType::Map(item(f), *sorted),
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(item).collect()),
        t => t.clone(),
    }
}

#[derive(Debug)]
struct Renamed {
    renames: std::collections::HashMap<String, String>, // table column -> the file's name of it
    nested: std::collections::HashMap<String, Under>, // the file's name of a nested column it holds otherwise than the table -> the table's
    lost: std::collections::HashSet<String>, // the file's names of its INTERVAL columns, whose months its reader drops
    physical: SchemaRef, // the file's columns
    inner: Arc<dyn datafusion::physical_expr_adapter::PhysicalExprAdapter>,
}

impl datafusion::physical_expr_adapter::PhysicalExprAdapter for Renamed {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> datafusion::error::Result<Arc<dyn PhysicalExpr>> {
        use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion::Jump};
        use datafusion::physical_expr::expressions::Column;
        // (from the top: a field read of a nested column as a whole, then a column by itself, and nothing below either)
        let renamed = expr.transform_down(|e| {
            if let Some(c) = e.downcast_ref::<Column>().filter(|c| self.lost.contains(self.in_file(c.name()))) {
                return Err(crate::codes::for_datafusion(crate::codes::coded("0A000", format!("column {} holds a Parquet INTERVAL, whose months this version's reader loses: write it as text (CAST(… AS VARCHAR)) in the file", c.name()))));
            }
            if let Some(field) = self.field(&e)? {
                return Ok(Transformed::new(field, true, Jump));
            }
            let Some(c) = e.downcast_ref::<Column>() else { return Ok(Transformed::no(e)) };
            let name = self.in_file(c.name());
            let renamed = name != c.name();
            let column = if renamed { Arc::new(Column::new(name, c.index())) } else { e.clone() };
            Ok(match self.nested.get(name) {
                Some(under) => Transformed::new(Arc::new(Nested { of: column, under: under.clone() }), true, Jump),
                None if renamed => Transformed::yes(column),
                None => Transformed::no(e),
            })
        })?.data;
        self.inner.rewrite(renamed)
    }
}

impl Renamed {
    /// The file's name of the table's column `name`.
    fn in_file<'a>(&'a self, name: &'a str) -> &'a str { self.renames.get(name).map_or(name, |n| n.as_str()) }

    /// `e`, a read of one field of a nested column (`s['a']['b']`, in the table's names), as a read of the file's own field,
    /// made the table's (`Nested`); NULL where the file lacks it. The field is still read by name from the column itself:
    /// DataFusion's Parquet reader takes a filter on such a field for its own from the table's schema alone (the plan then
    /// filters nowhere else), and drops it without a word where it then finds anything between the two (12-22 audit H1).
    fn field(&self, e: &Arc<dyn PhysicalExpr>) -> datafusion::error::Result<Option<Arc<dyn PhysicalExpr>>> {
        use datafusion::physical_expr::{expressions::{Column, Literal}, ScalarFunctionExpr};
        let (mut of, mut keys) = (e, vec![]);
        while let Some(read) = field_read(of) {
            keys.extend(read.args()[1..].iter().rev());
            of = &read.args()[0];
        }
        let (Some(read), Some(c)) = (field_read(e), of.downcast_ref::<Column>()) else { return Ok(None) };
        let name = self.in_file(c.name());
        let Some(under) = self.nested.get(name).filter(|_| !self.lost.contains(name)) else { return Ok(None) }; // (`rewrite` refuses the column)
        let (mut named, mut to, mut file) = (&under.named, under.to.data_type(), self.physical.field_with_name(name)?.data_type());
        let mut args = vec![Arc::new(Column::new_with_schema(name, &self.physical)?) as Arc<dyn PhysicalExpr>];
        for key in keys.into_iter().rev() {
            let (DataType::Struct(ns), DataType::Struct(ts), DataType::Struct(fs)) = (named, to, file) else { return Ok(None) }; // (a map's key)
            let Some((n, t)) = ns.iter().zip(ts).find(|(_, t)| Some(t.name().as_str()) == key_of_field(key)) else { return Ok(None) };
            let Some(f) = fs.iter().find(|f| f.name() == n.name()) else {
                return Ok(Some(Arc::new(Literal::new(ScalarValue::try_from(read.return_type())?))));
            };
            args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(n.name().clone())))));
            (named, to, file) = (n.data_type(), t.data_type(), f.data_type());
        }
        let of = ScalarFunctionExpr::try_new(Arc::new(read.fun().clone()), args, &self.physical, Arc::new(read.config_options().clone()))?;
        let under = Under { named: named.clone(), to: read.return_field(&self.physical)?, push: under.push };
        Ok(Some(Arc::new(Nested { of: Arc::new(of), under })))
    }
}

/// `e` where it reads a struct's field or a map's key (`get_field`).
fn field_read(e: &Arc<dyn PhysicalExpr>) -> Option<&datafusion::physical_expr::ScalarFunctionExpr> {
    datafusion::physical_expr::ScalarFunctionExpr::try_downcast_func::<datafusion::functions::core::getfield::GetFieldFunc>(e.as_ref())
}

/// The name a `field_read`'s argument `key` gives, where it is a text.
fn key_of_field(key: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    key.downcast_ref::<datafusion::physical_expr::expressions::Literal>()?.value().try_as_str().flatten()
}

/// How a nested column of a file, or a field of one, is read as the table's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Under {
    named: DataType, // the table's type, its nested fields as the file names them (`as_file`)
    to: FieldRef, // the table's field
    push: bool, // whether a struct's NULLs are pushed into its fields (`loosened`)
}

/// A file's nested column, or a field of one (`field_read` of a column), read as the table's (`under`).
#[derive(Debug, Eq)]
struct Nested {
    of: Arc<dyn PhysicalExpr>,
    under: Under,
}

impl PartialEq for Nested {
    fn eq(&self, other: &Self) -> bool { self.of.eq(&other.of) && self.under == other.under }
}

impl std::hash::Hash for Nested {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.of.hash(state);
        self.under.hash(state);
    }
}

impl std::fmt::Display for Nested {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.of.fmt(f) }
}

impl PhysicalExpr for Nested {
    fn data_type(&self, _: &Schema) -> datafusion::error::Result<DataType> { Ok(self.under.to.data_type().clone()) }
    fn nullable(&self, schema: &Schema) -> datafusion::error::Result<bool> { self.of.nullable(schema) }
    fn return_field(&self, schema: &Schema) -> datafusion::error::Result<FieldRef> { Ok(Arc::new(self.under.to.as_ref().clone().with_nullable(self.of.nullable(schema)?))) }
    fn evaluate(&self, batch: &datafusion::arrow::array::RecordBatch) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::AsArray;
        let read = |e: &Arc<dyn PhysicalExpr>| e.evaluate(batch)?.into_array(batch.num_rows());
        let value = match field_read(&self.of).filter(|_| self.under.push) {
            // (a field's NULLs are those of the structs it is in too: pushed from the column down)
            Some(field) => field.args()[1..].iter().try_fold(pondra_base::nested::nulls_pushed(&read(&field.args()[0])?)?, |s, key| {
                let field = key_of_field(key).and_then(|k| s.as_struct_opt()?.column_by_name(k));
                field.cloned().ok_or_else(|| datafusion::error::DataFusionError::Internal(format!("no {key} in {}", s.data_type())))
            })?,
            None if self.under.push => pondra_base::nested::nulls_pushed(&read(&self.of)?)?,
            None => read(&self.of)?,
        };
        Ok(datafusion::logical_expr::ColumnarValue::Array(conformed(&value, &self.under.named, self.under.to.data_type())?))
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { vec![&self.of] }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> datafusion::error::Result<Arc<dyn PhysicalExpr>> {
        let [of]: [Arc<dyn PhysicalExpr>; 1] = children.try_into().map_err(|_| datafusion::error::DataFusionError::Internal("a nested column has one child".into()))?;
        Ok(Arc::new(Nested { of, under: self.under.clone() }))
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.of.fmt_sql(f) }
}

/// What names the fields of files written without ids go by (`name_mapping`): a name a file may use for a column -> its id, and
/// each field's id, at any depth -> the names it goes by (a nested one's name says nothing without its struct).
#[derive(Debug, Default)]
pub(crate) struct Mapping {
    pub(crate) columns: std::collections::HashMap<String, i64>,
    pub(crate) names: std::collections::HashMap<i64, Vec<String>>,
}

/// Iceberg's name mapping (`schema.name-mapping.default`), as `Mapping`.
fn name_mapping(json: &str) -> Mapping {
    fn walk(v: &serde_json::Value, out: &mut std::collections::HashMap<i64, Vec<String>>) {
        for m in v.as_array().into_iter().flatten() {
            if let Some(id) = m["field-id"].as_i64() {
                out.insert(id, m["names"].as_array().into_iter().flatten().filter_map(|n| n.as_str().map(str::to_string)).collect());
            }
            walk(&m["fields"], out);
        }
    }
    let v: serde_json::Value = serde_json::from_str(json).unwrap_or_default();
    let mut names = std::collections::HashMap::new();
    walk(&v, &mut names);
    let columns = v.as_array().into_iter().flatten().flat_map(|m| {
        let id = m["field-id"].as_i64();
        m["names"].as_array().into_iter().flatten().filter_map(move |n| Some((n.as_str()?.to_string(), id?)))
    }).collect();
    Mapping { columns, names }
}

/// A file's URL in one spelling: `file:/abs/path`, one slash (as Iceberg Java and Hadoop name a local file), as the
/// `file:///abs/path` it is (as `url_of` and `ListingTableUrl::parse` read it); any other as it is.
pub fn one_spelling(path: &str) -> std::borrow::Cow<'_, str> {
    match path.strip_prefix("file:/").filter(|rest| !rest.starts_with('/')) {
        Some(rest) => format!("file:///{rest}").into(),
        None => path.into(),
    }
}

/// A file's object path in its store (as the log names it: escapes kept), whichever way its URL is spelled (`one_spelling`).
pub(crate) fn key_of(path: &str, root: &url::Url) -> Result<String> {
    let path = &*one_spelling(path);
    match path.contains("://") {
        true => Ok(path[root[..url::Position::BeforePath].len()..].trim_start_matches('/').to_string()),
        false => Ok(file_url(path).and_then(|u| datafusion::object_store::path::Path::from_url_path(u.path()).ok()).map_or_else(|| path.trim_start_matches('/').to_string(), |p| p.to_string())), // (this machine's: the whole path, `C:/…` on Windows)
    }
}

/// A file's row count from its footer (for a file its table doesn't count).
async fn footer_rows(ctx: &datafusion::prelude::SessionContext, store: &ObjectStoreUrl, key: &str, size: u64) -> Result<u64> {
    let s = ctx.runtime_env().object_store(store)?;
    let meta = datafusion::object_store::ObjectMeta { location: datafusion::object_store::path::Path::parse(key)?, last_modified: Default::default(), size, e_tag: None, version: None };
    let footer = datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata::new(s.as_ref(), &meta).fetch_metadata().await?;
    Ok(footer.file_metadata().num_rows() as u64)
}

/// Each file's deleted rows (positions, sorted) from its list of deletes (by value: none here).
pub(crate) async fn gone(ctx: &datafusion::prelude::SessionContext, lists: &[Vec<Delete>]) -> Result<Vec<Option<Arc<Vec<u64>>>>> {
    let positions = positions(ctx, lists).await?;
    let mut loaded = vec![];
    for deletes in lists {
        loaded.push(deleted(ctx, deletes, &positions)); // (a loop, not a closure: Send across every lifetime)
    }
    futures::future::try_join_all(loaded).await
}

/// The rows of the position-delete files among these deletes: data file -> positions.
async fn positions(ctx: &datafusion::prelude::SessionContext, lists: &[Vec<Delete>]) -> Result<std::collections::HashMap<String, Vec<u64>>> {
    use datafusion::arrow::array::{AsArray, Array};
    let mut wanted: Vec<String> = lists.iter().flatten().filter_map(|d| match d {
        Delete::Positions { path, .. } => Some(as_url(path)),
        _ => None,
    }).collect();
    wanted.sort();
    wanted.dedup();
    let mut out: std::collections::HashMap<String, Vec<u64>> = Default::default();
    if wanted.is_empty() {
        return Ok(out);
    }
    let ours: std::collections::HashSet<&str> = lists.iter().flatten().filter_map(|d| match d {
        Delete::Positions { file, .. } => Some(file.as_str()),
        _ => None,
    }).collect();
    let df = ctx.read_parquet(wanted, Default::default()).await?.select_columns(&["file_path", "pos"])?;
    for b in df.collect().await? {
        let paths = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8)?;
        let (paths, pos) = (paths.as_string::<i32>(), datafusion::arrow::compute::cast(b.column(1), &datafusion::arrow::datatypes::DataType::UInt64)?);
        let pos = pos.as_primitive::<datafusion::arrow::datatypes::UInt64Type>();
        for i in (0..b.num_rows()).filter(|i| !paths.is_null(*i) && ours.contains(paths.value(*i))) {
            out.entry(paths.value(i).to_string()).or_default().push(pos.value(i));
        }
    }
    Ok(out)
}

/// A file's deleted rows (positions, sorted), from its deletes.
async fn deleted(ctx: &datafusion::prelude::SessionContext, deletes: &[Delete], positions: &std::collections::HashMap<String, Vec<u64>>) -> Result<Option<Arc<Vec<u64>>>> {
    if !deletes.iter().any(|d| !matches!(d, Delete::Equality { .. })) {
        return Ok(None);
    }
    let mut out = vec![];
    for d in deletes {
        match d {
            Delete::Inline { z85: text, size } => out.extend(roaring_array(z85(text)?.get(..*size as usize).context("an inline deletion vector cut short")?)?),
            Delete::Vector { path, offset, size } => {
                let b = range(ctx, path, *offset, 4 + *size).await?;
                out.extend(roaring_array(&b[4..])?); // (after its size; its checksum after it)
            }
            Delete::Blob { path, offset, size } => {
                let b = range(ctx, path, *offset, *size).await?;
                ensure!(b.len() >= 12 && b[4..8] == [0xD1, 0xD3, 0x39, 0x64], "{path}: not a deletion-vector-v1 blob");
                out.extend(portable64(&b[8..b.len() - 4])?);
            }
            Delete::Positions { file, .. } => out.extend(positions.get(file).into_iter().flatten().copied()),
            Delete::Equality { .. } => {} // (by value: `without_equal`)
        }
    }
    out.sort_unstable();
    out.dedup();
    Ok(Some(Arc::new(out)))
}

/// `size` bytes of an object from `offset`.
async fn range(ctx: &datafusion::prelude::SessionContext, path: &str, offset: u64, size: u64) -> Result<bytes::Bytes> {
    let url = listed(path)?;
    let store = ctx.runtime_env().object_store(&url)?;
    Ok(datafusion::object_store::ObjectStoreExt::get_range(&store, &datafusion::object_store::path::Path::parse(url.prefix().as_ref())?, offset..offset + size).await?)
}

/// Which containers (files, or a lake's manifests of them) `stats` says can hold rows matching all of `filters`, over
/// `schema`. Anything they can't decide is kept.
pub fn may_match(stats: &dyn PruningStatistics, filters: &[Expr], schema: &SchemaRef) -> Vec<bool> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    let all = vec![true; stats.num_containers()];
    let Some(expr) = filters.iter().cloned().reduce(Expr::and) else { return all };
    let unqualified = expr.transform(|e| Ok(match e {
        Expr::Column(c) => Transformed::yes(Expr::Column(Column::new_unqualified(c.name))),
        e => Transformed::no(e),
    }));
    let pruned = || -> Result<Vec<bool>> {
        let df_schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
        let phys = datafusion::physical_expr::create_physical_expr(&unqualified?.data, &df_schema, &Default::default(), &Default::default())?;
        Ok(datafusion::physical_optimizer::pruning::PruningPredicateBuilder::new().with_file_schema(schema.clone()).try_build(phys)?.prune(stats)?)
    };
    pruned().unwrap_or(all)
}

/// A column's least and greatest value in each batch (of a file's hot columns, or of a log tail; null: none known), and
/// each batch's nulls and rows, as Parquet's statistics give them for a row group.
pub type Bounds = Arc<[ArrayRef; 4]>;

/// Each batch's least and greatest value, for a column whose order can rule a batch out: not
/// floats (a NaN sorts apart, invariant 65) or strings (rarely in order, and costly to keep).
pub fn bounds(arrays: &[ArrayRef]) -> Option<Bounds> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::compute::{max, min};
    use datafusion::arrow::datatypes::*;
    fn ends<T: ArrowPrimitiveType>(a: &ArrayRef) -> Option<(ScalarValue, ScalarValue)>
    where
        T::Native: datafusion::arrow::datatypes::ArrowNativeTypeOp,
    {
        let p = a.as_primitive::<T>();
        Some((ScalarValue::new_primitive::<T>(min(p), a.data_type()).ok()?, ScalarValue::new_primitive::<T>(max(p), a.data_type()).ok()?))
    }
    let one = |a: &ArrayRef| match a.data_type() {
        DataType::Int8 => ends::<Int8Type>(a),
        DataType::Int16 => ends::<Int16Type>(a),
        DataType::Int32 => ends::<Int32Type>(a),
        DataType::Int64 => ends::<Int64Type>(a),
        DataType::UInt8 => ends::<UInt8Type>(a),
        DataType::UInt16 => ends::<UInt16Type>(a),
        DataType::UInt32 => ends::<UInt32Type>(a),
        DataType::UInt64 => ends::<UInt64Type>(a),
        DataType::Date32 => ends::<Date32Type>(a),
        DataType::Date64 => ends::<Date64Type>(a),
        DataType::Timestamp(TimeUnit::Second, _) => ends::<TimestampSecondType>(a),
        DataType::Timestamp(TimeUnit::Millisecond, _) => ends::<TimestampMillisecondType>(a),
        DataType::Timestamp(TimeUnit::Microsecond, _) => ends::<TimestampMicrosecondType>(a),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => ends::<TimestampNanosecondType>(a),
        DataType::Time32(TimeUnit::Second) => ends::<Time32SecondType>(a),
        DataType::Time32(TimeUnit::Millisecond) => ends::<Time32MillisecondType>(a),
        DataType::Time64(TimeUnit::Microsecond) => ends::<Time64MicrosecondType>(a),
        DataType::Time64(TimeUnit::Nanosecond) => ends::<Time64NanosecondType>(a),
        DataType::Decimal128(..) => ends::<Decimal128Type>(a),
        _ => None,
    };
    let (lo, hi): (Vec<_>, Vec<_>) = arrays.iter().map(one).collect::<Option<Vec<_>>>()?.into_iter().unzip();
    let count = |n: fn(&ArrayRef) -> usize| Arc::new(datafusion::arrow::array::UInt64Array::from_iter_values(arrays.iter().map(|a| n(a) as u64))) as ArrayRef;
    Some(Arc::new([ScalarValue::iter_to_array(lo).ok()?, ScalarValue::iter_to_array(hi).ok()?, count(|a| a.null_count()), count(|a| a.len())]))
}

/// Whether `bounds` works out a column of type `t` (numbers but floats, dates, times, decimals).
pub fn has_bounds(t: &DataType) -> bool { bounds(&[datafusion::arrow::array::new_null_array(t, 0)]).is_some() }

/// What a scan knows of each of its files before opening it: its columns' ranges (`statistics`) and its partition
/// values. DataFusion's own check of a file reads only exact ranges, and these are bounds (a log's, which a deletion
/// vector or a cut string leaves loose), kept inexact so no answer is read from them: so `Files` checks them itself.
struct Known<'a> {
    files: &'a [File],
    schema: &'a SchemaRef, // the scan's: the files' columns, then the partition's (then the row number, never known)
    in_files: usize,       // how many of its columns the files hold
}

impl Known<'_> {
    fn values(&self, c: &Column, max: bool) -> Option<ArrayRef> {
        let i = self.schema.index_of(&c.name).ok()?;
        let null = ScalarValue::try_from(self.schema.field(i).data_type()).ok()?;
        let value = |f: &File| match i.checked_sub(self.in_files) {
            None => f.stats.column_statistics.get(i).and_then(|s| if max { &s.max_value } else { &s.min_value }.get_value().cloned()),
            Some(p) => f.partition.get(p).filter(|v| !v.is_null()).cloned(),
        };
        ScalarValue::iter_to_array(self.files.iter().map(|f| value(f).unwrap_or_else(|| null.clone()))).ok()
    }
}

impl PruningStatistics for Known<'_> {
    fn min_values(&self, c: &Column) -> Option<ArrayRef> { self.values(c, false) }
    fn max_values(&self, c: &Column) -> Option<ArrayRef> { self.values(c, true) }
    fn num_containers(&self) -> usize { self.files.len() }
    fn null_counts(&self, _: &Column) -> Option<ArrayRef> { None }
    fn row_counts(&self) -> Option<ArrayRef> { None }
    fn contained(&self, _: &Column, _: &std::collections::HashSet<ScalarValue>) -> Option<datafusion::arrow::array::BooleanArray> { None }
}

/// A table's data files, read as one.
#[derive(Debug)]
pub struct Files {
    pub store: ObjectStoreUrl,  // where they are (`s3://bucket`)
    pub file_schema: SchemaRef, // the columns in the files, by the names written there
    pub partition: Vec<FieldRef>, // columns a file's place gives (Delta's partition values), after them
    pub files: Vec<File>,
    pub adapter: Option<Arc<dyn datafusion::physical_expr_adapter::PhysicalExprAdapterFactory>>, // (columns matched by field id)
    pub row: Option<FieldRef>, // each row's place in its file, last (`file_formats::place`; a format that `numbers` its rows)
}

#[derive(Debug, Clone)]
pub struct File {
    pub key: String, // its object's path in the store, as listed (percent-encoded where it is)
    pub size: u64,
    pub rows: u64,
    pub partition: Vec<ScalarValue>,
    pub deleted: Option<Arc<Vec<u64>>>, // the positions of its deleted rows, sorted
    pub range: Option<(u64, u64)>,      // only its rows from .0 to (not including) .1
    pub only: Option<Arc<Vec<u64>>>,    // only its rows at these positions, sorted
    pub bytes: Option<(u64, u64)>,      // only its row groups whose middle is in these bytes: a split of it (`table_formats::Split`)
    pub stats: Arc<datafusion::common::Statistics>, // (its file columns': partition values add theirs)
    pub modified: Option<i64>, // its listing's time, nanoseconds (`DataFile::modified`); a lake file's none
    pub format: &'static dyn crate::file_formats::TableFileFormat, // what it is written in (`file_formats::of`)
    pub groups: Vec<u64>, // where its row groups start, if its entry says (`DataFile::split_offsets`)
    pub words: Vec<String>, // the columns whose word lists it carries (`DataFile::words`; none for another format's file)
}

#[async_trait::async_trait]
impl TableProvider for Files {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(self.file_schema.fields().iter().cloned().chain(self.partition.iter().cloned()).chain(self.row.clone()).collect::<Vec<_>>()))
    }

    fn table_type(&self) -> TableType { TableType::Base }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]) // (row groups and pages skipped by them; the filter stays above)
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // A file whose ranges hold no row the filters keep is left out unopened: over the web, a footer is a request.
        let schema = self.schema();
        let kept = may_match(&Known { files: &self.files, schema: &schema, in_files: self.file_schema.fields().len() }, filters, &schema);
        let files: Vec<File> = self.files.iter().zip(kept).filter(|(_, k)| *k).map(|(f, _)| f.clone()).collect();
        if files.is_empty() {
            let projected = match projection {
                Some(p) => Arc::new(schema.project(p)?),
                None => schema,
            };
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(projected)));
        }
        // (a table whose files are in more than one format: one scan of each format's, side by side)
        let by_format = crate::file_formats::grouped(files, |f| Ok::<_, datafusion::error::DataFusionError>(f.format))?;
        let mut plans = vec![];
        for (format, files) in by_format {
            plans.push(self.plan(state, format, files, &schema, projection, limit).await?);
        }
        match plans.len() {
            1 => Ok(plans.pop().expect("a plan")),
            _ => datafusion::physical_plan::union::UnionExec::try_new(plans),
        }
    }
}

impl Files {
    /// A scan of `files`, all of them in `entry`'s format.
    async fn plan(&self, state: &dyn Session, entry: &'static dyn crate::file_formats::TableFileFormat, mut files: Vec<File>, schema: &SchemaRef, projection: Option<&Vec<usize>>, limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let placed = self.file_schema.fields().len() + self.partition.len(); // (the place column's index: last)
        if self.row.is_some() && !entry.numbers() && projection.is_none_or(|p| p.contains(&placed)) {
            let file = files.first().map_or("a file", |f| f.key.as_str());
            return Err(datafusion::common::DataFusionError::NotImplemented(format!("{file}: each row's place in its file is read (a row id), which this build's {} can't give", entry.name())));
        }
        let format = entry.reader(state);
        let table = datafusion::datasource::table_schema::TableSchema::builder(self.file_schema.clone()).with_table_partition_cols(self.partition.clone()).with_virtual_columns(self.row.clone().into_iter().collect::<Vec<_>>()).build();
        let source = format.file_source(table);
        // Files dealt to the partitions by size, each partition a run of them.
        let parts = state.config().target_partitions().max(1);
        let mut groups: Vec<(u64, Vec<datafusion::datasource::listing::PartitionedFile>)> = vec![(0, vec![]); parts];
        let count = files.len();
        files.order_by(|a, b| b.size.cmp(&a.size).then(a.key.cmp(&b.key)));
        for f in files {
            let mut pf = datafusion::datasource::listing::PartitionedFile::new_from_meta(datafusion::object_store::ObjectMeta {
                location: datafusion::object_store::path::Path::parse(&f.key).map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?,
                // (the time its footer was cached under at planning: a footer cached as of another time is read again)
                last_modified: f.modified.map(chrono::DateTime::from_timestamp_nanos).unwrap_or_default(),
                size: f.size,
                e_tag: None,
                version: None,
            })
            .with_partition_values(f.partition.clone()).with_extension(RangesOfRows { starts: f.groups, words: f.words });
            if f.partition.iter().all(|v| !v.is_null()) {
                pf = pf.with_statistics(f.stats.clone()); // (a NULL folder's value would be taken for one without NULLs)
            }
            if f.deleted.is_some() || f.range.is_some() || f.only.is_some() {
                let rows = crate::file_formats::Rows { count: f.rows, gone: f.deleted.as_deref().map_or(&[], |g| g.as_slice()), range: f.range, only: f.only.as_deref().map(|o| o.as_slice()) };
                pf = entry.select(pf, &rows).ok_or_else(|| datafusion::common::DataFusionError::NotImplemented(format!("{}: its rows are read by their places (deleted rows, or a part of it), which this build's {} can't", f.key, entry.name())))?;
            }
            if let Some((from, to)) = f.bytes {
                pf.range = Some(datafusion::datasource::listing::FileRange { start: from as i64, end: to as i64 });
            }
            let least = groups.iter_mut().min_by_key(|g| g.0).expect("a partition");
            least.0 += f.bytes.map_or(f.size, |(from, to)| to - from);
            least.1.push(pf);
        }
        let known: Vec<_> = groups.iter().flat_map(|g| g.1.iter()).filter_map(|f| f.statistics.clone()).collect();
        let stats = match known.len() == count {
            true => datafusion::common::Statistics::try_merge_iter(known.iter().map(|s| s.as_ref()), schema)?,
            false => datafusion::common::Statistics::new_unknown(schema),
        };
        let groups = groups.into_iter().filter(|g| !g.1.is_empty()).map(|g| FileGroup::new(g.1)).collect();
        let config = FileScanConfigBuilder::new(self.store.clone(), source).with_file_groups(groups).with_statistics(stats).with_projection_indices(projection.cloned())?.with_limit(limit).with_expr_adapter(self.adapter.clone()).build();
        format.create_physical_plan(state, config).await
    }
}

// ---------------------------------------------------------------- deletion vectors

/// A deletion vector's positions: RoaringBitmapArray in Delta's "portable" form (Iceberg's
/// `deletion-vector-v1` blob is the same bitmap): a magic number, the count of 32-bit bitmaps,
/// then each as its high 32 bits and a standard roaring bitmap.
pub fn roaring_array(b: &[u8]) -> Result<Vec<u64>> {
    ensure!(b.len() >= 12, "a deletion vector of {} bytes", b.len());
    ensure!(u32::from_le_bytes(b[0..4].try_into()?) == 1681511377, "not a deletion vector (its magic number)");
    let (n, mut at, mut out) = (u64::from_le_bytes(b[4..12].try_into()?), 12, vec![]);
    for _ in 0..n {
        let high = u32::from_le_bytes(b.get(at..at + 4).context("a deletion vector cut short")?.try_into()?) as u64;
        let (low, used) = roaring(&b[at + 4..])?;
        out.extend(low.into_iter().map(|l| (high << 32) | l as u64));
        at += 4 + used;
    }
    out.sort_unstable();
    Ok(out)
}

/// A standard 32-bit roaring bitmap (the portable serialization): its values, and its length.
pub fn roaring(b: &[u8]) -> Result<(Vec<u32>, usize)> {
    let u16s = |at: usize| -> Result<u16> { Ok(u16::from_le_bytes(b.get(at..at + 2).context("a bitmap cut short")?.try_into()?)) };
    let u32s = |at: usize| -> Result<u32> { Ok(u32::from_le_bytes(b.get(at..at + 4).context("a bitmap cut short")?.try_into()?)) };
    let cookie = u32s(0)?;
    let (count, runs, mut at) = match cookie & 0xFFFF {
        12347 => {
            let count = (cookie >> 16) as usize + 1;
            let flags = b.get(4..4 + count.div_ceil(8)).context("a bitmap cut short")?.to_vec();
            (count, Some(flags), 4 + count.div_ceil(8))
        }
        _ if cookie == 12346 => (u32s(4)? as usize, None, 8),
        _ => bail!("not a roaring bitmap (cookie {cookie})"),
    };
    let is_run = |i: usize| runs.as_ref().is_some_and(|f| f[i / 8] & (1 << (i % 8)) != 0);
    let headers: Vec<(u32, usize)> = (0..count).map(|i| Ok((u16s(at + 4 * i)? as u32, u16s(at + 4 * i + 2)? as usize + 1))).collect::<Result<_>>()?;
    at += 4 * count;
    if runs.is_none() || count >= 4 {
        at += 4 * count; // (offsets to each container: not needed reading them in order)
    }
    let mut out = vec![];
    for (i, (key, card)) in headers.into_iter().enumerate() {
        let base = key << 16;
        if is_run(i) {
            let n = u16s(at)? as usize;
            for r in 0..n {
                let (start, len) = (u16s(at + 2 + 4 * r)? as u32, u16s(at + 4 + 4 * r)? as u32);
                out.extend((start..=start + len).map(|v| base | v));
            }
            at += 2 + 4 * n;
        } else if card > 4096 {
            for w in 0..1024 {
                let word = u64::from_le_bytes(b.get(at + 8 * w..at + 8 * w + 8).context("a bitmap cut short")?.try_into()?);
                (0..64).filter(|bit| word & (1 << bit) != 0).for_each(|bit| out.push(base | (w as u32 * 64 + bit)));
            }
            at += 8192;
        } else {
            for j in 0..card {
                out.push(base | u16s(at + 2 * j)? as u32);
            }
            at += 2 * card;
        }
    }
    Ok((out, at))
}

/// A 64-bit roaring bitmap in the portable form without Delta's magic number (Iceberg's
/// deletion vectors): the count of 32-bit bitmaps, then each as its high bits and a bitmap.
pub fn portable64(b: &[u8]) -> Result<Vec<u64>> {
    let mut with = 1681511377u32.to_le_bytes().to_vec();
    with.extend_from_slice(b);
    roaring_array(&with)
}

/// Positions as Delta's deletion vector (the other way from `roaring_array`): a RoaringBitmapArray
/// in the portable form — the magic number, then a 32-bit roaring bitmap per high half, of array
/// containers (4,096 values or fewer) and bitmap containers.
pub fn roaring_bytes(positions: &[u64]) -> Vec<u8> {
    let mut by_high: std::collections::BTreeMap<u32, std::collections::BTreeMap<u16, Vec<u16>>> = Default::default();
    for p in positions {
        by_high.entry((p >> 32) as u32).or_default().entry((p >> 16) as u16).or_default().push(*p as u16);
    }
    let mut b = 1681511377u32.to_le_bytes().to_vec();
    b.extend((by_high.len() as u64).to_le_bytes());
    for (high, containers) in by_high {
        b.extend(high.to_le_bytes());
        b.extend(12346u32.to_le_bytes()); // (no run containers)
        b.extend((containers.len() as u32).to_le_bytes());
        for (key, lows) in &containers {
            b.extend(key.to_le_bytes());
            b.extend(((lows.len() - 1) as u16).to_le_bytes());
        }
        let mut at = 8 + 8 * containers.len();
        for lows in containers.values() {
            b.extend((at as u32).to_le_bytes());
            at += if lows.len() > 4096 { 8192 } else { 2 * lows.len() };
        }
        for lows in containers.values() {
            match lows.len() > 4096 {
                true => {
                    let mut words = [0u64; 1024];
                    lows.iter().for_each(|l| words[*l as usize / 64] |= 1 << (l % 64));
                    words.iter().for_each(|w| b.extend(w.to_le_bytes()));
                }
                false => lows.iter().for_each(|l| b.extend(l.to_le_bytes())),
            }
        }
    }
    b
}

const Z85: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Bytes as Z85 (`z85` reads it back), padded with zeros to a multiple of four first.
pub fn z85_of(bytes: &[u8]) -> String {
    let mut out = String::new();
    for chunk in bytes.chunks(4) {
        let mut word = [0u8; 4];
        word[..chunk.len()].copy_from_slice(chunk);
        let (mut n, mut digits) = (u32::from_be_bytes(word) as u64, [0u8; 5]);
        for d in digits.iter_mut().rev() {
            *d = Z85[(n % 85) as usize];
            n /= 85;
        }
        out.push_str(std::str::from_utf8(&digits).expect("ASCII"));
    }
    out
}

/// Z85, the base-85 of Delta's inline deletion vectors and of the UUIDs naming their files.
pub fn z85(s: &str) -> Result<Vec<u8>> {
    const ALPHABET: &[u8] = Z85;
    let value = |c: u8| ALPHABET.iter().position(|a| *a == c).with_context(|| format!("{:?} isn't Z85", c as char));
    ensure!(s.len() % 5 == 0, "Z85 comes in fives, not {} characters", s.len());
    let mut out = Vec::with_capacity(s.len() / 5 * 4);
    for chunk in s.as_bytes().chunks(5) {
        let mut n = 0u64;
        for &c in chunk {
            n = n * 85 + value(c)? as u64;
        }
        out.extend_from_slice(&(n as u32).to_be_bytes());
    }
    Ok(out)
}

/// The fields of a schema, by name (for errors: what a table has).
pub fn names(s: &Schema) -> String { s.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(", ") }

/// A field, nullable (a table read from files may hold a NULL anywhere).
pub fn field(name: &str, t: datafusion::arrow::datatypes::DataType) -> FieldRef { Arc::new(Field::new(name, t, true)) }

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    use datafusion::arrow::record_batch::RecordBatch;

    /// A branch's table with files in its base's bucket and in its own is read a bucket at a time: one scan reads one store.
    #[test]
    fn files_of_two_buckets_are_read_apart() {
        let file = |p: &str| crate::data_file::DataFile { path: p.into(), ..Default::default() };
        let (base, own, more) = (file("_base/ab/t/1.parquet"), file("t/2.parquet"), file("_base/ab/t/3.parquet"));
        let full = |p: &str| crate::store::base_path(p).map_or_else(|| format!("s3://dev/x/{p}"), |(_, rest)| format!("s3://prod/{rest}"));
        let paths = |files: &[&crate::data_file::DataFile]| by_store(full, files).iter().map(|g| g.iter().map(|f| f.path.clone()).collect::<Vec<_>>()).collect::<Vec<_>>();
        assert_eq!(paths(&[&base, &own, &more]), [vec!["_base/ab/t/1.parquet", "_base/ab/t/3.parquet"], vec!["t/2.parquet"]]);
        assert_eq!(paths(&[&own]), [vec!["t/2.parquet"]]);
        assert!(paths(&[]).is_empty());
    }

    /// A member's splits of one of another engine's files (step 11.9): one Parquet file of 10 row groups cut into 3 and
    /// into 7 ranges at cuts that fall inside row groups, each range read alone, reads every row once across them; and a
    /// count of one range is its own rows, not the whole file's from its statistics.
    #[tokio::test]
    async fn a_files_ranges_read_each_row_once() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-ranges-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(1000)).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..10_000))])?)?;
        w.close()?;
        let bytes = std::fs::metadata(&path)?.len();
        let file = crate::data_file::DataFile { path: format!("file://{}", path.display()), bytes, rows: 10_000, ..Default::default() };
        let read = |cut: Option<(u64, u64)>| {
            let (file, schema) = (file.clone(), schema.clone());
            async move {
                let ctx = datafusion::prelude::SessionContext::new();
                if let Some(r) = cut {
                    let by = [(file.path.clone(), vec![r])].into_iter().collect();
                    ctx.state_ref().write().config_mut().set_extension(Arc::new(Ranges { by, read: Default::default() }));
                }
                let df = read(&ctx, &[&file], &schema, None).await?;
                let n = df.clone().count().await?;
                let ids: Vec<i64> = df.collect().await?.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
                anyhow::Ok((n, ids))
            }
        };
        assert_eq!(read(None).await?.0, 10_000);
        for k in [3u64, 7] {
            let mut all = vec![];
            for i in 0..k {
                let (n, ids) = read(Some((i * bytes / k, (i + 1) * bytes / k))).await?;
                assert_eq!(n, ids.len(), "a range's count is its own rows (range {i} of {k})");
                all.extend(ids);
            }
            all.sort_unstable();
            assert_eq!(all, (0..10_000).collect::<Vec<_>>(), "{k} ranges: every row once");
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A column its partition gives, which the file doesn't hold, reads that value in every row, whole and in each of a
    /// file's two ranges (`Outside::constants`), and a filter on another value leaves the file's rows out.
    #[tokio::test]
    async fn a_partitions_value_is_in_every_row_of_every_range() -> Result<()> {
        use datafusion::arrow::datatypes::Int32Type;
        use datafusion::prelude::{col, lit};
        let dir = std::env::temp_dir().join(format!("pondra-constants-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("t.parquet");
        let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true).with_metadata([("PARQUET:field_id".to_string(), "1".to_string())].into())]));
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(1000)).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, file_schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(file_schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..10_000))])?)?;
        w.close()?;
        let bytes = std::fs::metadata(&path)?.len();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("p", DataType::Int32, true)]));
        let table = Table { field_ids: [("id".to_string(), 1), ("p".to_string(), 2)].into(), ..Default::default() };
        let outside = Outside { rows: Some(10_000), constants: vec![(2, crate::bounds::Bound(7i32.to_le_bytes().to_vec()))], ..Default::default() };
        let file = crate::data_file::DataFile { path: format!("file://{}", path.display()), bytes, rows: 10_000, outside: Some(Box::new(outside)), ..Default::default() };
        let read = |cut: Option<(u64, u64)>| {
            let (file, schema, table) = (file.clone(), schema.clone(), table.clone());
            async move {
                let ctx = datafusion::prelude::SessionContext::new();
                if let Some(r) = cut {
                    let by = [(file.path.clone(), vec![r])].into_iter().collect();
                    ctx.state_ref().write().config_mut().set_extension(Arc::new(Ranges { by, read: Default::default() }));
                }
                let df = read(&ctx, &[&file], &schema, Some(&table)).await?;
                let n = df.clone().count().await?;
                let ps: Vec<Option<i32>> = df.collect().await?.iter().flat_map(|b| b.column(1).as_primitive::<Int32Type>().iter().collect::<Vec<_>>()).collect();
                anyhow::Ok((n, ps))
            }
        };
        let (n, ps) = read(None).await?;
        assert_eq!(n, 10_000);
        assert!(ps.iter().all(|p| *p == Some(7)), "every row holds its partition's value");
        let half = bytes / 2;
        let (a, b) = (read(Some((0, half))).await?, read(Some((half, bytes))).await?);
        assert!(a.1.iter().chain(&b.1).all(|p| *p == Some(7)), "every row of every range holds it");
        assert_eq!(a.0 + b.0, 10_000, "the two ranges have every row once");
        let ctx = datafusion::prelude::SessionContext::new();
        let filtered = super::read(&ctx, &[&file], &schema, Some(&table)).await?.filter(col("p").eq(lit(8i32)))?.count().await?;
        assert_eq!(filtered, 0, "a filter on another value leaves the file's rows out");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A split of a file with deleted rows keeps the whole file's deletes and adds its range (12-01 audit L4): each range
    /// read alone leaves out exactly the deleted rows in it, so across 3 and 7 ranges every row not deleted is read once.
    /// The file's deletes are an Iceberg position-delete file naming every seventh row, and a run of rows across a cut.
    #[tokio::test]
    async fn a_files_ranges_with_deleted_rows_read_each_kept_row_once() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-ranges-del-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let (path, deletes) = (dir.join("t.parquet"), dir.join("deletes.parquet"));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(1000)).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..10_000))])?)?;
        w.close()?;
        let named = format!("file://{}", path.display());
        let gone: Vec<i64> = (0..10_000).filter(|i| i % 7 == 0 || (4_990..5_010).contains(i)).collect();
        let pos_schema = Arc::new(Schema::new(vec![Field::new("file_path", DataType::Utf8, false), Field::new("pos", DataType::Int64, false)]));
        let paths = datafusion::arrow::array::StringArray::from_iter_values(gone.iter().map(|_| named.as_str()));
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&deletes)?, pos_schema.clone(), None)?;
        w.write(&RecordBatch::try_new(pos_schema, vec![Arc::new(paths), Arc::new(Int64Array::from(gone.clone()))])?)?;
        w.close()?;
        let bytes = std::fs::metadata(&path)?.len();
        let delete = Delete::Positions { path: format!("file://{}", deletes.display()), file: named.clone(), rows: 0, bytes: 0 };
        let outside = Outside { deletes: vec![delete], rows: Some(10_000), ..Default::default() };
        let file = crate::data_file::DataFile { path: named, bytes, rows: 10_000, outside: Some(Box::new(outside)), ..Default::default() };
        let read = |cut: Option<(u64, u64)>| {
            let (file, schema) = (file.clone(), schema.clone());
            async move {
                let ctx = datafusion::prelude::SessionContext::new();
                if let Some(r) = cut {
                    let by = [(file.path.clone(), vec![r])].into_iter().collect();
                    ctx.state_ref().write().config_mut().set_extension(Arc::new(Ranges { by, read: Default::default() }));
                }
                let df = read(&ctx, &[&file], &schema, None).await?;
                let n = df.clone().count().await?;
                let ids: Vec<i64> = df.collect().await?.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
                anyhow::Ok((n, ids))
            }
        };
        let kept: Vec<i64> = (0..10_000).filter(|i| gone.binary_search(i).is_err()).collect();
        assert_eq!(read(None).await?.1.len(), kept.len(), "the whole file, its deleted rows left out");
        for k in [3u64, 7] {
            let mut all = vec![];
            for i in 0..k {
                let (n, ids) = read(Some((i * bytes / k, (i + 1) * bytes / k))).await?;
                assert_eq!(n, ids.len(), "a range's count is its own kept rows (range {i} of {k})");
                all.extend(ids);
            }
            all.sort_unstable();
            assert_eq!(all, kept, "{k} ranges: every row not deleted, once");
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A list of structs whose fields the file names under each other's ids (the table's `a` is id 2, the file's `b`): `as_file`
    /// names the file's fields as it has them, and `conformed` reads each of the table's by its id, whatever the item's kind.
    #[test]
    fn a_list_of_structs_is_matched_by_the_ids_of_its_fields() -> Result<()> {
        use datafusion::arrow::array::{AsArray, FixedSizeListArray, Int32Array};
        use datafusion::arrow::datatypes::{Fields, Int32Type};
        let id = |n: &str, i: i32| Field::new(n, DataType::Int32, true).with_metadata([("PARQUET:field_id".to_string(), i.to_string())].into());
        let table = DataType::List(Arc::new(Field::new("element", DataType::Struct(vec![id("a", 2), id("b", 1)].into()), true)));
        let file_item = Arc::new(Field::new("element", DataType::Struct(vec![id("a", 1), id("b", 2)].into()), true));
        let file = DataType::FixedSizeList(file_item.clone(), 2);
        let names: std::collections::HashMap<i64, Vec<String>> = Default::default();
        let ids = [100i64, 2, 1]; // (the element's, then a's and b's)
        let named = as_file(&table, &mut ids.iter(), &file, &names);
        assert_eq!(named, DataType::List(Arc::new(Field::new("element", DataType::Struct(vec![id("b", 2), id("a", 1)].into()), true))), "each field named as the file has its id");
        let values = datafusion::arrow::array::StructArray::try_new(Fields::from(vec![id("a", 1), id("b", 2)]), vec![Arc::new(Int32Array::from(vec![1, 1])) as ArrayRef, Arc::new(Int32Array::from(vec![2, 2]))], None)?;
        // (a file without ids goes by the mapping, where there is one: a field it doesn't name is in no such file, whatever its name)
        let plain = DataType::Struct(vec![Field::new("a", DataType::Int32, true), Field::new("b", DataType::Int32, true)].into());
        let by = |names: &[(i64, &str)]| {
            let names = names.iter().map(|(i, n)| (*i, vec![n.to_string()])).collect();
            let DataType::Struct(fields) = as_file(&DataType::Struct(vec![id("a", 2), id("b", 1)].into()), &mut [2i64, 1].iter(), &plain, &names) else { panic!("a struct") };
            fields.iter().map(|f| f.name().clone()).collect::<Vec<_>>()
        };
        assert_eq!((by(&[]), by(&[(2, "b")])), (vec!["a".into(), "b".into()], vec!["b".to_string(), "\u{1}missing:b".into()]), "by name with no mapping, by it alone with one");
        let column = Arc::new(FixedSizeListArray::try_new(file_item, 2, Arc::new(values), None)?) as ArrayRef;
        let out = conformed(&column, &named, &table)?;
        assert_eq!(out.data_type(), &table, "the table's type");
        let items = out.as_list::<i32>().values().as_struct().clone();
        let ints = |n: &str| items.column_by_name(n).expect("a field").as_primitive::<Int32Type>().values().to_vec();
        assert_eq!((ints("a"), ints("b")), (vec![2, 2], vec![1, 1]), "a is the file's id-2 field, b its id-1 one");
        Ok(())
    }

    /// `file:/abs/path` (one slash: Iceberg Java's and Hadoop's local files) is the object `file:///abs/path` names, in the
    /// store `url_of` gives it: as the manifest list, its data and delete files read where they are.
    #[test]
    fn a_file_url_with_one_slash_is_the_same_object() -> Result<()> {
        for path in ["file:/tmp/t/data/a.parquet", "file:///tmp/t/data/a.parquet"] {
            let url = url_of(path)?;
            assert_eq!((&url[..url::Position::BeforePath], key_of(path, &url)?.as_str()), ("file://", "tmp/t/data/a.parquet"), "{path}");
        }
        Ok(())
    }
}
