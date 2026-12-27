//! Files committed where they were written (ADR-029 §1, §2, §7): another engine's append through
//! the Iceberg catalog, a bulk INSERT's files, costs the leader a commit, never a copy of the rows.
//! The node that takes another engine's commit reads each file's Parquet footer once, to check it
//! holds what the writer's manifest says and fits the table, and to keep its columns' ranges for
//! skipping. The leader commits the files through the log (`file`): recorded with their lineage
//! where they need one (a block of row ids, the commit, its time), from which reads give their
//! rows' system columns (`lake_scan::adopted`) until a merge writes them out; named by the commit's
//! segment, for the log's readers; and followed by the table's views in the same commit.
use crate::store::{json, table_key, DataFile, Lake, Lineage, TableMeta};
use anyhow::{ensure, Context, Result};
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Can another engine's files be the table's as they are? Not a table with renamed or dropped
/// columns: Delta readers match a file's columns by name, and the table's files keep the stored
/// names (ADR-022). Those appends are copied, as round 25 did. A partitioned table's files must
/// each hold one partition value, which a writer does when the table publishes its spec
/// (`iceberg::Layout`). Not a bucketed table's (`bucket(n, c)`): a file's footer gives its column's range, which says its
/// day or its truncated value but not its bucket, so those appends are copied too, split as the table's own writes are
/// (audit 11-21 M1). (A keyed table's: not yet.) Not a table with checks: no footer says a row holds a condition (a NOT NULL
/// its null counts do, `footer`), so its rows are copied through them (`write::write_files`): a row that breaks a CHECK is
/// refused (23514), and what the others find commits with them. Not a table with FOREIGN KEYs checked on writes either (`links`),
/// nor one with a column of a held type (`rules::typed::held`): no footer says a `varchar(n)` value's length, which the
/// Postgres port sends as the column's typmod (`pg::typmod`), nor that a uuid is spelled the one way, a json value parses
/// or a jsonb one has its keys sorted and once, all of which `=`, GROUP BY and DISTINCT count on, so their rows are copied
/// through `rules::checked` (22001, 22P02, or written the one way; 12-11 audit M5). Nor one with an enum column, named or
/// inline: no footer says a value is one of its labels, and the Postgres port sends a named one as its type (22P02).
pub fn fits_as_written(meta: &TableMeta) -> bool {
    !meta.mapped() && meta.key.is_empty() && (meta.partition.is_none() || Recordings::get().is_some_and(|c| (c.followable)(meta))) && !bucketed(meta) && values_unchecked(meta).is_none()
}

/// Why no file of the table's can vouch for its values, when none can: the rules `fits_as_written` gives (a column of a held
/// type, an enum, CHECKs, expectations, FOREIGN KEYs checked on writes), in words a user reads. None when the table has none
/// of them. Shared with `iceberg_own::prepare`, which refuses an engine's data files for the same reason.
pub fn values_unchecked(meta: &TableMeta) -> Option<String> {
    let as_stored = |h: &str| crate::type_names::places(h).is_some() && crate::type_names::rounded_to(h).is_none(); // (a TIMESTAMP(6): its storage says it all)
    if let Some(c) = meta.list().columns.iter().find(|c| c.held.as_deref().is_some_and(|h| crate::rules::typed::held(h) && !as_stored(h))) {
        return Some(format!("its column {} is of type {}", c.name, c.held.as_deref().unwrap_or_default()));
    }
    if let Some(c) = meta.list().columns.iter().find(|c| c.labels.is_some()) {
        return Some(format!("its column {} is an enum", c.name));
    }
    if !meta.checks.is_empty() {
        return Some("it has CHECK constraints".into());
    }
    if !meta.expect.is_empty() {
        return Some("it has expectations".into());
    }
    if meta.links().next().is_some() {
        return Some("it has FOREIGN KEYs checked on writes".into());
    }
    None
}

/// Is a field of the table's partition spec a bucket?
fn bucketed(meta: &TableMeta) -> bool {
    let spec = meta.partition.as_deref().and_then(|p| crate::partition::Spec::parse(p).ok());
    spec.is_some_and(|s| s.fields.iter().any(|f| matches!(f.transform, crate::partition::Transform::Bucket(_))))
}

/// Another engine's commit, as the leader records it (`record`).
#[derive(Serialize, Deserialize)]
pub struct Commit {
    pub table: String,
    pub snapshot: i64, // the writer's snapshot id: the version published for it carries it
    pub(crate) summary: serde_json::Map<String, Value>,
    pub(crate) uuid: Option<String>,        // assert-table-uuid
    pub(crate) parent: Option<Option<i64>>, // assert-ref-snapshot-id on main (Some(None): no snapshot yet)
    pub(crate) incoming: Vec<DataFile>,     // the writer's data files (paths in the lake, rows, bytes)
    pub(crate) cleanup: Vec<String>,        // its manifest list and the manifests it added
    /// The files become the table's as written (`adopt.rs`), their footers read and checked.
    #[serde(default)]
    pub(crate) adopt: bool,
    /// The table's files it takes out (a copy-on-write change: ADR-029 §2), paths in the lake.
    #[serde(default)]
    pub(crate) removed: Vec<String>,
    /// Those rows as the table's own files, written by the node that took the commit (a table
    /// whose files the writer can't lay out as its own: `adopt::fits_as_written`).
    pub(crate) written: Option<crate::write::Files>,
    /// Its position-delete files (merge-on-read: ADR-029 §4), paths in the lake, rows, bytes…
    #[serde(default)]
    pub(crate) deletes: Vec<DataFile>,
    /// …the table's files each one names, as the node that took the commit read them (a file's
    /// path, the delete naming it, how many of its rows)…
    #[serde(default)]
    pub(crate) deleted: Vec<(String, crate::scan::Delete, u64)>,
    /// …and the delete files it takes out (those of the files it takes out).
    #[serde(default)]
    pub(crate) undeleted: Vec<String>,
    /// Its equality-delete files, each with the field ids it deletes by (a keyed table's key).
    #[serde(default)]
    pub(crate) equality: Vec<(DataFile, Vec<i64>)>,
    /// A keyed table's change as rows for the log (`keyed`): Arrow IPC, base64; how many of them are
    /// delete markers.
    #[serde(default)]
    pub(crate) rows: Option<String>,
    #[serde(default)]
    pub(crate) marked: u64,
    /// The table's last filled column when its files were read (`TableMeta::filled`): they may lack one added since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) filled: Option<String>,
}

impl Commit {
    pub(crate) fn job(&self) -> String { format!("iceberg:{}:{}", self.table, self.snapshot) }
}

/// The leader's answer when the table changed since the writer read it: 409, so it retries.
pub const CONFLICT: &str = "the table changed since the writer read it";

/// What the Iceberg part does with other engines' commits (`iceberg.rs`): one, or none. Without it no engine commits, and a
/// partitioned table's appends are copied (no writer lays its files out by the table's spec).
pub struct Recording {
    /// Can a writer follow a partitioned table's spec, so that each file it writes holds one partition value
    /// (`iceberg::Layout::followable`)?
    pub followable: fn(&TableMeta) -> bool,
    /// Leader, under the lake's lock: record other engines' commits, all or none (`iceberg::record`).
    pub record: for<'a> fn(&'a Lake, &'a crate::log::Sequencer, Vec<Commit>, &'a [String], &'a str, u64) -> futures::future::BoxFuture<'a, Result<serde_json::Value>>,
}

/// The registry's Iceberg part, for other engines' commits: one, or none.
#[derive(Default)]
pub struct Recordings(Option<&'static Recording>);

impl crate::registry::Section for Recordings {
    const NAME: &'static str = "iceberg commits";
}

impl Recordings {
    pub fn set(&mut self, c: &'static Recording) { self.0 = Some(c) }
    /// This build's Iceberg part, if it has one.
    pub fn get() -> Option<&'static Recording> { crate::registry::get().find::<Recordings>().and_then(|c| c.0) }
}

/// Leader, under the lake's lock: other engines' commits recorded (`Recording::record`); refused by name in a build without
/// the Iceberg part.
pub async fn record(lake: &Lake, seq: &crate::log::Sequencer, commits: Vec<Commit>, nodes: &[String], me: &str, retain_ms: u64) -> Result<serde_json::Value> {
    let c = Recordings::get().ok_or_else(|| crate::codes::coded("0A000", format!("this build has no Iceberg part: another engine's commit needs it: {}", crate::codes::IN_THE_STANDARD_BUILD)))?;
    (c.record)(lake, seq, commits, nodes, me, retain_ms).await
}

#[cfg(test)]
mod as_written_tests {
    use super::*;

    /// A file whose footer has no count of a column's NULLs says no partition for it: its reader takes the count for none
    /// (`no_null_count.parquet`: `s` has NULLs, and its statistics say none of them).
    #[tokio::test]
    async fn a_file_that_doesnt_count_its_nulls_says_no_partition() -> Result<()> {
        use datafusion::parquet::file::metadata::ParquetMetaDataReader;
        let bytes = bytes::Bytes::from_static(include_bytes!("../tests/fixtures/scan/no_null_count.parquet"));
        let md = ParquetMetaDataReader::new().parse_and_finish(&bytes)?;
        let schema = datafusion::parquet::arrow::parquet_to_arrow_schema(md.file_metadata().schema_descr(), md.file_metadata().key_value_metadata())?;
        let meta = TableMeta::made(crate::store::Made { columns: vec![("s".into(), "Utf8".into())], ..Default::default() });
        let err = partition(&md, &schema, &meta, "s", "f.parquet", 6).unwrap_err();
        assert!(format!("{err:#}").contains("doesn't count the NULLs"), "{err:#}");
        Ok(())
    }

    /// A day's or a truncated value's file is taken as written, its part from its footer's range; a bucket's is copied,
    /// since no range says its bucket (audit 11-21 M1: a PyIceberg append to a bucketed table was refused).
    #[test]
    fn a_bucketed_tables_appends_are_copied() {
        let made = |spec: &str| {
            let columns = vec![("id".into(), "Int64".into()), ("ts".into(), "Timestamp(Microsecond, None)".into())];
            let mut meta = TableMeta::made(crate::store::Made { columns, ..Default::default() });
            meta.partition = Some(spec.into());
            meta
        };
        assert!(fits_as_written(&made("day(ts)")) && fits_as_written(&made("truncate(10, id), day(ts)")));
        assert!(!fits_as_written(&made("bucket(4, id)")) && !fits_as_written(&made("day(ts), bucket(16, id)")));
    }

    /// A table with a CHECK takes another engine's files through it, not as written: a footer can't say a row holds it.
    #[test]
    fn a_checked_tables_appends_are_copied_through_its_checks() {
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        assert!(fits_as_written(&meta));
        meta.checks = vec![("t_id_check".into(), "id > 0".into())];
        assert!(!fits_as_written(&meta));
    }

    /// A table with a column of a held type takes another engine's files through its rules too: no footer says a value's
    /// length, a uuid's spelling or a jsonb value's key order (12-11 audit M5: a Spark append of an upper-case uuid was kept
    /// as written, and `=` then told it from Pondra's own). A plain text column doesn't stop it.
    #[test]
    fn a_varchar_tables_appends_are_copied_through_its_rules() {
        let made = |held: &str| {
            let columns = vec![("id".into(), "Int64".into()), ("s".into(), "Utf8".into())];
            TableMeta::made(crate::store::Made { columns, sql_types: [("s".to_string(), held.to_string())].into(), ..Default::default() })
        };
        for held in ["varchar(3)", "uuid", "json", "jsonb"] {
            assert!(!fits_as_written(&made(held)), "{held}");
        }
        let plain = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into()), ("s".into(), "Utf8".into())], ..Default::default() });
        assert!(fits_as_written(&plain));
    }

    /// A table with an enum column, named or inline, takes another engine's files through its rules: no footer says a value
    /// is one of its labels.
    #[test]
    fn an_enum_tables_appends_are_copied_through_its_rules() {
        let made = |of: Option<&str>| {
            let columns = vec![("id".into(), "Int64".into()), ("m".into(), "Utf8".into())];
            let labels = crate::table_record::Enum { of: of.map(String::from), labels: vec!["sad".into(), "ok".into()] };
            TableMeta::made(crate::store::Made { columns, enums: [("m".to_string(), labels)].into(), ..Default::default() })
        };
        assert!(!fits_as_written(&made(Some("mood"))) && !fits_as_written(&made(None)));
    }
}

/// The files' footers, read once each (a ranged read), checked against the manifest's counts and
/// the table's columns (a column's type as the table's; a NOT NULL column never NULL), and their
/// columns' ranges and NULLs kept on each, under the table's stored names.
pub async fn footers(lake: &Lake, table: &str, meta: &TableMeta, files: &mut [DataFile]) -> Result<()> {
    let ctx = lake.session();
    let checked: Vec<DataFile> = futures::stream::iter(files.iter().cloned()).map(|f| footer(lake, &ctx, table, meta, f)).buffered(16).try_collect().await?;
    files.clone_from_slice(&checked);
    Ok(())
}

async fn footer(lake: &Lake, ctx: &datafusion::prelude::SessionContext, table: &str, meta: &TableMeta, mut f: DataFile) -> Result<DataFile> {
    use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
    let url = crate::scan::listed(&lake.full(&f.path))?;
    let store = ctx.runtime_env().object_store(&url)?;
    let object = object_store_df::ObjectMeta { location: url.prefix().clone(), last_modified: Default::default(), size: f.bytes, e_tag: None, version: None };
    let md = datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata::new(store.as_ref(), &object).fetch_metadata().await.with_context(|| format!("{}: its Parquet footer", f.path))?;
    let rows = md.file_metadata().num_rows() as u64;
    ensure!(rows == f.rows, "{}: its manifest says {} rows, the file holds {rows}", f.path, f.rows);
    let schema = datafusion::parquet::arrow::parquet_to_arrow_schema(md.file_metadata().schema_descr(), md.file_metadata().key_value_metadata())?;
    let (mut ranges, mut nulls) = (crate::bounds::Values::new(), vec![]);
    let list = meta.column_list();
    for col in list.stored_order() {
        let (stored, name, want) = (&col.stored, col.name.as_str(), crate::answer::dtype(&col.dtype)?);
        let not_null = meta.col(stored).is_some_and(|c| c.not_null);
        let Some(field) = in_file(&schema, col.id as i64, name) else {
            ensure!(!not_null, "{}: it has no column {name}, which is NOT NULL in {table}", f.path);
            nulls.push(stored.clone());
            continue;
        };
        ensure!(same(field.data_type(), &want), "{}: its column {name} is {}, {table}'s is {}", f.path, field.data_type(), crate::answer::type_name(&want));
        let c = StatisticsConverter::try_new(field.name(), &schema, md.file_metadata().schema_descr())?.with_missing_null_counts_as_zero(false);
        let counts = c.row_group_null_counts(md.row_groups().iter())?;
        let (known, held) = (counts.null_count() == 0, counts.iter().flatten().sum::<u64>());
        ensure!(!not_null || (known && held == 0), "{}: {name} is NOT NULL in {table}, and the file {}", f.path, if known { "holds a NULL there" } else { "doesn't say it holds none" });
        if !known || held > 0 {
            nulls.push(stored.clone());
        }
        if ranges.len() < 32 && !want.is_floating() {
            if let Some(range) = crate::manifest::from_footer(&md, &schema, field.name()).filter(|(lo, hi)| !lo.is_null() && !hi.is_null()) {
                ranges.insert(stored.clone(), range);
            }
        }
    }
    if let Some(spec) = &meta.partition {
        (f.part, f.spec) = (partition(&md, &schema, meta, spec, &f.path, rows)?, meta.spec);
    }
    ((f.stats, f.bounds), f.nulls, f.sizes) = (crate::bounds::kept(&ranges, crate::format::typed(lake).await?), Some(nulls), crate::manifest::sizes(&md));
    Ok(f)
}

/// The one part a file's rows hold (as `partition::split` names it), by its footer's ranges of the partition's
/// columns; a file holding more than one is refused by name, and so is any file of a table bucketed by a column: a
/// bucket isn't in order with its column, so no range says which one the rows are in.
fn partition(md: &datafusion::parquet::file::metadata::ParquetMetaData, schema: &Schema, meta: &TableMeta, spec: &str, path: &str, rows: u64) -> Result<String> {
    use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
    let parsed = crate::partition::Spec::parse(spec)?;
    ensure!(!parsed.fields.iter().any(|f| matches!(f.transform, crate::partition::Transform::Bucket(_))), "{path}: its footer can't say which bucket ({spec}) its rows are in; a bucketed table takes its rows with INSERT … SELECT");
    let list = meta.column_list();
    let (mut fields, mut values) = (vec![], vec![]);
    for col in parsed.columns() {
        let column = list.of_stored(col).context("the partition's column")?;
        let (name, t) = (column.name.as_str(), crate::answer::dtype(&column.dtype)?);
        let field = in_file(schema, column.id as i64, name).with_context(|| format!("{path}: it has no column {name}, which {spec} partitions by"))?;
        let c = StatisticsConverter::try_new(field.name(), schema, md.file_metadata().schema_descr())?.with_missing_null_counts_as_zero(false);
        let counts = c.row_group_null_counts(md.row_groups().iter())?;
        ensure!(counts.null_count() == 0, "{path}: its footer doesn't count the NULLs of {name}, so it doesn't say which partition ({spec}) it holds");
        let nulls: u64 = counts.iter().flatten().sum();
        let (lo, hi) = match nulls {
            n if n == rows => (ScalarValue::try_from(&t)?, ScalarValue::try_from(&t)?),
            0 => crate::manifest::from_footer(md, schema, field.name()).with_context(|| format!("{path}: its footer doesn't say which partition ({spec}) it holds"))?,
            _ => anyhow::bail!("{path}: it holds rows of more than one partition ({spec}: {name} null and not); the table's partition spec, as it publishes it, puts each in a file of its own"),
        };
        values.push(datafusion::arrow::compute::cast(&ScalarValue::iter_to_array([lo, hi])?, &t)?);
        // (marked as its type, so the part is the value as the type shows it: an INET's address, `partition::split`)
        let out = Field::new(col, t, true);
        fields.push(match meta.held_of(col).and_then(crate::column_types::named) {
            Some(held) => crate::column_types::mark(out, held),
            None => out,
        });
    }
    let batch = datafusion::arrow::array::RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), values)?;
    let parts: Vec<String> = crate::partition::split(spec, vec![batch])?.into_iter().map(|(p, _)| p).collect();
    ensure!(parts.len() == 1, "{path}: it holds rows of more than one partition ({spec}: {}); the table's partition spec, as it publishes it, puts each in a file of its own", parts.join(", "));
    Ok(parts.into_iter().next().expect("one"))
}

/// The file's column for the table's column: by its field id (Iceberg's: the stored column's
/// place), else by the name SQL knows it by.
fn in_file<'a>(schema: &'a Schema, id: i64, name: &str) -> Option<&'a Field> {
    let by_id = schema.fields().iter().find(|f| f.metadata().get("PARQUET:field_id").and_then(|i| i.parse::<i64>().ok()) == Some(id));
    by_id.or_else(|| schema.fields().iter().find(|f| f.name() == name)).map(|f| f.as_ref())
}

/// The same type, as far as a reader of the table can tell: strings, binaries and lists however
/// they are laid out, a time zone's name aside.
pub(crate) fn same(file: &DataType, table: &DataType) -> bool {
    fn plain(t: &DataType) -> DataType {
        match t {
            DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
            DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
            DataType::Timestamp(u, tz) => DataType::Timestamp(*u, tz.as_ref().map(|_| "UTC".into())),
            DataType::List(f) | DataType::LargeList(f) | DataType::ListView(f) | DataType::LargeListView(f) => DataType::List(Field::new("item", plain(f.data_type()), true).into()),
            t => t.clone(),
        }
    }
    plain(file) == plain(table)
}

/// An own table's pointer moved (I9d, `CREATE TABLE … USING iceberg`'s): from the metadata file its writer wrote on top of, to
/// the one it wrote, `job`'s, both lake-relative (`data/{folder}/metadata/…`). The leader moves it only while the table's entry
/// names `from` (`write::record_pointer`, `file`), in one commit with the job's mark.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)] // (a leader refuses what it doesn't know rather than drop it: `txn::Commit::sent`, 12-14 audit H1)
pub struct Pointer {
    pub table: String,
    pub job: String,
    pub from: String,
    pub to: String,
    /// The columns the metadata at `to` adds to its schema, (name, type) as the record types them: appended to the entry's in
    /// the same commit (I9 piece 10, `iceberg_own::add_columns`), so its reads see every field the metadata has.
    #[serde(default)]
    pub columns: Vec<(String, String)>,
    /// The rows its snapshot added, which a COPY's load record keeps (`copy::entries`, 12-14 audit M3). None: not said (a REST
    /// commit's, a transaction's, a node's from before), which a load record counts 0 of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
}

/// One table's part of a file commit (`file`): the files it puts in, the files it takes out, and
/// the rows of its files it deletes by position (a file's path, the delete that names it, how
/// many rows), once (`job`). `new`: the table, if the commit makes it (a bulk INSERT's).
#[derive(Clone, Default)]
pub struct FileCommit {
    pub table: String,
    pub job: String,
    pub added: Vec<DataFile>,
    /// Whether `added` are a bulk write's of this lake (`write::write_files`), whose rows are all new: any ids they hold are let go (`with_ids`).
    pub ours: bool,
    pub removed: Vec<String>,
    pub deleted: Vec<(String, crate::scan::Delete, u64)>,
    pub new: Option<TableMeta>,
    /// The producer its commit is recorded under, once: `job:{job}` if None (a view's filling names its own, `fill:{id}`,
    /// which says the view is filled: `views::Streamed`).
    pub producer: Option<String>,
    /// Another engine's own id for the version its commit makes, and its summary's keys (ADR-028, `stamps::name`).
    pub name: Option<(i64, serde_json::Map<String, serde_json::Value>)>,
    /// Rows its files' checks derived (their counts and the rows they left out: `write::Files::findings`), committed with its
    /// job's mark, once (`log::Append::also`).
    pub also: Vec<(String, RecordBatch)>,
    /// An own table's metadata pointer moved, (from, to) (I9d, `Pointer`): its entry's `ext.urls[0]`, checked to be `from` under
    /// the lake's lock and set to `to` in this commit, which adds, removes and deletes no file.
    pub pointer: Option<(String, String)>,
    /// …and the columns its new metadata adds, (name, type), appended to the entry after the pointer's check (`Pointer::columns`).
    pub columns: Vec<(String, String)>,
    /// …and the rows its snapshot added (`Pointer::rows`), which its job's load record keeps in place of its files' (it has none).
    pub rows: Option<u64>,
    /// Who made its files' rows (W1): its `Filing::by`, and its job mark's `Src::by`.
    pub by: Option<crate::log::By>,
    /// When the write of `added` began, by the lake's bucket's clock (`Lake::bucket_ms`): one from long ago is looked at first
    /// (`still_there`).
    pub began: Option<i64>,
    /// As of which commits its rows' parents were read (`Part::parents`): None when no check of ours met its rows (another
    /// engine's, a view's), so an enforced key's parents are not looked at; Some(empty) for rows checked with no key read.
    /// Looked at again once, when one let a key go since (`links::files_met`).
    pub parents: Option<BTreeMap<String, u64>>,
    /// The COPY INTO files `added` was made of together, each one's job (the first is `job`) and its rows (`write::Files::loads`): each has its
    /// mark and its load record in this commit. Empty: `job`'s alone.
    pub loads: Vec<(String, u64)>,
}

impl FileCommit {
    fn producer(&self) -> String { self.producer.clone().unwrap_or_else(|| format!("job:{}", self.job)) }
}

/// Leader, under the lake's lock: files into tables, files out of them and rows of their files
/// deleted by position, as one commit through the log (ADR-029 §7), all of it or none (another
/// engine's transaction over several tables is one). The files are recorded as the tables' where
/// they were written (one without its rows' system columns gets a lineage: ids from this node's
/// block, its rows' `_version` and times this commit's); the commit's segment names them for the
/// log's readers (the change feed, Kafka topics, `/watch`, tasks); and the views that follow a
/// table derive their rows from the new files' rows, and take back the rows taken out or deleted
/// (those files must still be the table's: else 409), in the same catalog write. The commit's
/// number, or None if its jobs were in already. A GROUP BY or row view that joins one of the tables works the groups or
/// rows the files touch out again in the commit (`views::LOCKED`, M18b), its source's appends held meanwhile.
pub async fn file(lake: &Lake, seq: &crate::log::Sequencer, commits: &[FileCommit]) -> Result<Option<u64>> {
    crate::views::LOCKED.scope(true, file_locked(lake, seq, commits)).await
}

/// How long a write's files wait for the commit that names them before its leader looks whether they are all there still: half
/// the day the sweep leaves an object no entry names (`tier::collect_orphans`).
const UNNAMED_FOR_MS: i64 = 12 * 3_600_000;

/// Did a write begin so long ago (`began`, by the bucket's clock) that the sweep may have taken a file it put (`still_there`)?
pub(crate) fn long_ago(lake: &Lake, began: Option<i64>) -> bool { began.is_some_and(|at| lake.bucket_ms() - at >= UNNAMED_FOR_MS) }

/// Refuses a write into `table` that ran so `long_ago` that the sweep took one of the files it put (`paths`) as no write's: its
/// rows would be recorded, and gone (12-22 hunt C5). A file commit's under the lake's lock, as the sweep is. (54000, not 40001:
/// run again as it is, the statement would take as long.)
pub(crate) async fn still_there(lake: &Lake, table: &str, paths: Vec<String>) -> Result<()> {
    let looked = futures::stream::iter(paths.into_iter().map(|p| {
        let store = lake.store.clone();
        async move {
            match object_store::ObjectStoreExt::head(&store, &object_store::path::Path::from(p.as_str())).await {
                Err(object_store::Error::NotFound { .. }) => Ok(true),
                other => other.map(|_| false).with_context(|| format!("looking for {p}")),
            }
        }
    }));
    match looked.buffer_unordered(64).try_any(|gone| async move { gone }).await? {
        true => Err(crate::codes::coded("54000", format!("the write into {table} took so long that files it wrote first were let go of as no write's (a day after they were put): write its rows in parts"))),
        false => Ok(()),
    }
}

/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn file_locked<'a>(lake: &'a Lake, seq: &'a crate::log::Sequencer, commits: &'a [FileCommit]) -> futures::future::BoxFuture<'a, Result<Option<u64>>> {
    Box::pin(file_locked_body(lake, seq, commits))
}

/// `file_locked`'s body, as its box polls it.
async fn file_locked_body(lake: &Lake, seq: &crate::log::Sequencer, commits: &[FileCommit]) -> Result<Option<u64>> {
    use crate::log::{Append, Filing, Outcome, Src};
    let mut added = vec![];
    for c in commits {
        if long_ago(lake, c.began) {
            still_there(lake, &c.table, c.added.iter().map(|f| f.path.clone()).collect()).await?;
        }
        added.push(with_ids(lake, seq, &c.added, c.ours).await?);
    }
    // (as of which commits its rows' parents were read, and whether that was looked at again here)
    let (mut parents, mut met) = (commits.iter().map(|c| c.parents.clone()).collect::<Vec<_>>(), false);
    loop {
        let (mut filings, mut marks, mut followed, mut followed_by) = (vec![], vec![], std::collections::BTreeMap::new(), std::collections::BTreeMap::new());
        let inline = crate::views::inline(lake).await?;
        for ((c, added), parents) in commits.iter().zip(&added).zip(&parents) {
            let mut meta = match lake.cat.get::<TableMeta>(&table_key(&c.table)).await? {
                Some(m) => m,
                None => c.new.clone().with_context(|| format!("no table {}", c.table))?,
            };
            if let Some(f) = meta.kept_by().filter(|_| !c.added.is_empty() || !c.removed.is_empty() || !c.deleted.is_empty()) {
                return Err(TableMeta::kept_elsewhere(&c.table, f, "a file added, removed or deleted here isn't in its versions"));
            }
            if let Some((from, to)) = &c.pointer {
                // (I9d: moved only from where its writer read it, else 40001; `write::record_pointer` says where it is first)
                match meta.ext.as_mut().filter(|s| s.format == "iceberg").and_then(|s| s.urls.first_mut()) {
                    Some(at) if *at == *from => *at = to.clone(),
                    _ => return Err(crate::codes::coded("40001", format!("could not serialize the write into {}: its metadata moved from {from} while it was written. Run it again", c.table))),
                }
            }
            anyhow::ensure!(c.columns.is_empty() || c.pointer.is_some(), "{}: columns added with no metadata of theirs", c.table);
            for (name, dtype) in &c.columns {
                if meta.live().any(|(_, n, _)| n == name) {
                    return Err(crate::codes::coded("42701", format!("column {name} of {} exists", c.table)));
                }
                meta.add_column(name, dtype, None, None);
            }
            if !c.added.is_empty() && (c.parents.is_none() || meta.enforced()) {
                crate::constraints::door(&meta, &c.table)?; // (an enforced UNIQUE's rows are checked on the leader: `constraints.rs`; our own rows were checked, enforced keys too)
            }
            if !c.added.is_empty() || !c.removed.is_empty() || !c.deleted.is_empty() {
                crate::views::not_taken_back(lake, &c.table, &meta).await?; // (a keyed table's rows its views take back are looked up on the leader)
            }
            if (!c.removed.is_empty() || !c.deleted.is_empty()) && meta.expect.iter().any(crate::rules::whole::is_whole) {
                // (the rows its files took out would be read back to take theirs back: not yet)
                return Err(crate::codes::coded("0A000", format!("{} keeps whole-table rules' running totals, which another engine's delete or rewrite of its files would leave wrong: change its rows through Pondra (DELETE, UPDATE)", c.table)));
            }
            if (!c.removed.is_empty() || !c.deleted.is_empty()) && meta.kept_for.is_some() {
                // (the rows that name the ones its files take out are looked for by the leader's own writes only)
                return Err(crate::codes::coded("0A000", format!("a FOREIGN KEY that Pondra enforces names {}, and another engine's delete or rewrite of its files looks for no row that names it: change its rows through Pondra (DELETE, UPDATE)", c.table)));
            }
            if meta.looked_up && (!c.added.is_empty() || !c.removed.is_empty() || !c.deleted.is_empty()) {
                crate::views::can_follow_joined(lake, &c.table).await?; // (as a door's rows into a table views join: `constraints::append`)
                if let Some(v) = crate::views::filling(lake, &c.table).await? {
                    return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {}'s rows: commit again once it is (in a moment)", c.table)));
                }
            }
            let (removed, deleted) = carry(lake, &c.table, &meta, c).await?;
            let gone = take_out(lake, &c.table, &mut meta, &removed).await?;
            let hit = mark(lake, &c.table, &mut meta, &deleted).await?;
            if let Some((id, summary)) = &c.name {
                crate::stamps::name(&mut meta, *id, summary);
            }
            let mut files = added.clone();
            crate::sketch::add(&mut meta, &mut files);
            if inline.by_source.contains_key(&c.table) {
                followed.insert(c.table.clone(), rows(lake, &meta, &files, false).await?);
                followed_by.insert(c.table.clone(), c.producer()); // (the run its views' dropped rows name)
                let mut old = rows(lake, &meta, &gone, true).await?;
                for (f, deletes) in &hit {
                    for b in rows_deleted(lake, &meta, f, deletes, &sys_schema(&meta, true)?).await? {
                        old.push(crate::change::as_deleted(&meta.to_logical(&b)?)?);
                    }
                }
                if !old.is_empty() {
                    followed.insert(crate::sys::deleted(&c.table), old);
                    for (view, vmeta) in crate::views::row_views(lake, &c.table).await? {
                        crate::change::companion(lake, &view, &vmeta).await?; // (its rows of the old ones go there)
                    }
                }
            }
            let src = Src { producer: c.producer(), seq: 1, prev: None, door: false, for_table: None, by: c.by.clone(), keys: None }; // (the job, once)
            // (a COPY INTO file's record and the job mark of the version it replaces: in this commit, so the file's rows and its record land together)
            let (mut record, mut lost) = (vec![], vec![]);
            let own = [(c.job.clone(), c.rows.unwrap_or_else(|| c.added.iter().map(|f| f.rows).sum()))];
            for (job, rows) in if c.loads.is_empty() { &own[..] } else { &c.loads } {
                if let Some(load) = crate::copy::load_of(job) {
                    let (entry, old) = crate::copy::entries(lake, &load, job, *rows).await?;
                    record.extend(entry);
                    lost.extend(old);
                }
            }
            let none = RecordBatch::new_empty(crate::answer::schema(&meta.logical_columns())?);
            marks.push(Append { table: c.table.clone(), src, batch: none.clone(), ack: tokio::sync::oneshot::channel().0, placed: None, rules: parents.clone().and_then(crate::log::Against::read_at), also: c.also.clone(), followed: None });
            // (the other files' of one COPY INTO loaded with it: a mark each, so one loaded meanwhile refuses them all)
            marks.extend(c.loads.iter().skip(1).map(|(job, _)| {
                let src = Src { producer: format!("job:{job}"), seq: 1, prev: None, door: false, for_table: None, by: c.by.clone(), keys: None };
                Append { table: c.table.clone(), src, batch: none.clone(), ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None }
            }));
            filings.push(Filing { table: c.table.clone(), meta, added: files, removed: gone, deleted: hit, also: record, gone: lost, by: c.by.clone() });
        }
        let hold = crate::views::holding(lake, seq, &marks).await?; // (before it is packed: `change::queue_with`)
        let mut flush = crate::log::pack_with(lake, &marks, followed, followed_by).await?;
        flush.filed = filings;
        flush.checked = true; // (under the lake's lock: no hold sends it back, its own over the rows its views derived least of all)
        flush.hold = hold;
        match seq.submit(flush).await? {
            Outcome::Acks(a) if a.iter().any(|a| a.duplicate) => return Ok(None),
            // (a parent let a key go since its rows read it: none can go now, under this lock, so the keys its files name are looked up
            // again here, once, not all its rows written again. A key that is gone is refused, 23503)
            Outcome::Acks(a) if a.iter().any(|a| a.stale) && !met => {
                met = true;
                for (c, parents) in commits.iter().zip(&mut parents).filter(|(_, p)| p.as_ref().is_some_and(|p| !p.is_empty())) {
                    let m = lake.cat.meta(&table_key(&c.table)).await?.with_context(|| format!("no table {}", c.table))?;
                    *parents = Some(Box::pin(crate::links::files_met(lake, &c.table, &m, &c.added)).await?);
                }
            }
            // (still: sent back, as a statement's rows are; the next arm would write them as they are)
            Outcome::Acks(a) if a.iter().any(|a| a.stale) => return Err(crate::codes::coded("40001", crate::log::stale(&commits[0].table))),
            Outcome::Acks(a) => {
                for c in commits {
                    let mut meta: TableMeta = lake.cat.get(&table_key(&c.table)).await?.context("no table")?;
                    if meta.files.len() > 4 * crate::manifest::INLINE && crate::manifest::seal(lake, &c.table, &mut meta).await? {
                        lake.cat.commit(vec![(table_key(&c.table), json(&meta))], &[]).await?; // (a big INSERT's many files: sealed at once)
                    }
                }
                return Ok(Some(a[0].seg));
            }
            Outcome::Retry(r) if r.is_empty() => tokio::time::sleep(std::time::Duration::from_millis(10)).await, // (views changed: derive again)
            Outcome::Retry(_) => return Ok(None),
            Outcome::Refused(why) => anyhow::bail!(why),
        }
    }
}

/// Leader: another engine's change to a keyed table as the table's rows (`iceberg::keyed`: upserts,
/// delete markers before them) through the log, once (its job): new row ids from this node's block.
/// Whether they went in now (else they were in already).
pub async fn upserts(lake: &Lake, seq: &crate::log::Sequencer, table: &str, rows: RecordBatch, job: &str) -> Result<bool> {
    use crate::log::{Append, Outcome, Src};
    if let Some(m) = lake.cat.meta(&table_key(table)).await? {
        if let Some(f) = m.kept_by() {
            return Err(TableMeta::kept_elsewhere(table, f, "another engine's change to it doesn't come in through Pondra's log"));
        }
        // (a looked-up table's rows packed by another engine's change would come back stale, `log::commit`, and be dropped)
        if m.looked_up {
            return Err(crate::codes::coded("0A000", format!("GROUP BY views join {table}: another engine's change to it doesn't reach them yet")));
        }
        crate::views::not_taken_back(lake, table, &m).await?; // (nor views that take back the rows it replaces: B3)
        if !m.expect.is_empty() || m.links().next().is_some() || m.kept_for.is_some() {
            return Err(crate::codes::coded("0A000", format!("{table}'s EXPECT, ON VIOLATION DROP ROW and FOREIGN KEY checks, and those of a FOREIGN KEY that names it, don't reach another engine's change to a keyed table yet")));
        }
    }
    let first = loop {
        if let Some(first) = lake.ids.take(rows.num_rows() as u64) {
            break first;
        }
        lake.ids.refill(seq.block().await?);
    };
    let batch = crate::sys::stamp(&rows, first)?;
    let append = Append { table: table.into(), src: Src { producer: format!("job:{job}"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, batch, ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None };
    loop {
        match seq.submit(crate::log::pack(lake, std::slice::from_ref(&append)).await?).await? {
            Outcome::Retry(r) if r.is_empty() => tokio::time::sleep(std::time::Duration::from_millis(10)).await, // (views changed: derive again)
            Outcome::Acks(a) if a.iter().any(|a| a.refused) => anyhow::bail!("{table} has a UNIQUE constraint: another engine's change to it isn't checked"),
            Outcome::Acks(a) if a.iter().any(|a| a.stale) => anyhow::bail!("GROUP BY views joined {table} while another engine's change to it was written: run it again"),
            Outcome::Acks(a) => return Ok(a.iter().all(|a| !a.duplicate)),
            Outcome::Retry(_) => return Ok(false),
            Outcome::Refused(why) => anyhow::bail!(why),
        }
    }
}

/// A table's columns and, for a file commit's rows, the system columns known before it commits:
/// `_row_id` (the new rows'); and, for the old rows it takes out, `_created_at` and `_version` too.
fn sys_schema(meta: &TableMeta, old: bool) -> Result<datafusion::arrow::datatypes::SchemaRef> {
    let sys = crate::sys::columns();
    let mut columns = meta.to_columns();
    columns.extend(sys.iter().filter(|(c, _)| c == crate::text::ROW_ID || (old && (c == crate::text::CREATED || c == crate::text::VERSION))).cloned());
    crate::answer::schema(&columns)
}

/// A file commit's rows as the views that follow its table take them: under the names SQL knows,
/// with their `_row_id` (its `_version` and times are the commit's, not known yet); `old`, the
/// rows of files taken out, with the version each had (`_old_version`) and `_created_at` too.
async fn rows(lake: &Lake, meta: &TableMeta, files: &[DataFile], old: bool) -> Result<Vec<RecordBatch>> {
    if files.is_empty() {
        return Ok(vec![]);
    }
    let read = crate::query::files_once(lake, &lake.session(), &files.iter().collect::<Vec<_>>(), meta, &sys_schema(meta, old)?).await?;
    let batches = read.collect().await?;
    batches.iter().map(|b| {
        let b = meta.to_logical(b)?;
        if old { crate::change::as_deleted(&b) } else { Ok(b) }
    }).collect()
}

/// The rows of file `f`, as it was, at the places `deletes` name (the rows they delete), as
/// `schema`: its columns and system columns, by their stored names.
pub async fn rows_deleted(lake: &Lake, meta: &TableMeta, f: &DataFile, deletes: &[crate::scan::Delete], schema: &datafusion::arrow::datatypes::SchemaRef) -> Result<Vec<RecordBatch>> {
    let mut at = crate::lake_scan::deleted_rows(lake, &DataFile { deletes: deletes.to_vec(), ..f.clone() }).await?;
    if !f.deletes.is_empty() {
        let before: std::collections::HashSet<u64> = crate::lake_scan::deleted_rows(lake, f).await?.into_iter().collect();
        at.retain(|p| !before.contains(p)); // (deleted already)
    }
    if at.is_empty() {
        return Ok(vec![]);
    }
    Ok(crate::lake_scan::file_rows(lake, &lake.session(), f, meta, schema, crate::lake_scan::Pick::At(std::sync::Arc::new(at))).await?.collect().await?)
}

/// A writer's change to files Pondra rewrote since it read the table (merged, or rewritten once
/// mostly deleted: the same rows, their ids kept) is carried over to the files that hold those
/// rows now, as positions there: the rows of a file it takes out, or those its positions name.
/// Pondra's own upkeep then never fails another engine's commit; a row changed since does (409).
/// The files it takes out and the positions it deletes, as the table has them now.
async fn carry(lake: &Lake, table: &str, meta: &TableMeta, c: &FileCommit) -> Result<(Vec<String>, Vec<(String, crate::scan::Delete, u64)>)> {
    use crate::lake_scan::deleted_rows;
    use crate::scan::Delete;
    let mut live = meta.files.clone();
    // Sealed files' records are read only when a file named is not one of the open ones: an INSERT,
    // which names none, reads no manifest (with thousands of sealed files, that was most of its commit).
    if c.removed.iter().chain(c.deleted.iter().map(|d| &d.0)).any(|p| !meta.files.iter().any(|f| &f.path == p)) {
        for m in crate::manifest::list(lake, meta).await? {
            live.extend(crate::manifest::files(lake, &m).await?.iter().cloned());
        }
    }
    let here = |p: &str| live.iter().any(|f| f.path == p);
    let old = |p: &str| meta.replaced.iter().find(|f| f.path == p).cloned().with_context(|| format!("{}: {p} is no longer {table}'s (removed since the writer read it)", CONFLICT));
    let (mut removed, mut deleted, mut ids) = (vec![], vec![], vec![]);
    for p in c.removed.iter().filter(|p| !here(p)) {
        let f = old(p)?;
        let gone: std::collections::HashSet<u64> = deleted_rows(lake, &f).await?.into_iter().collect();
        ids.extend(crate::tier::ids_of(lake, meta, &f).await?.into_iter().enumerate().filter(|(i, _)| !gone.contains(&(*i as u64))).map(|(_, id)| id));
    }
    for (p, d, _) in c.deleted.iter().filter(|d| !here(&d.0)) {
        let f = old(p)?;
        let all = crate::tier::ids_of(lake, meta, &f).await?;
        ids.extend(deleted_rows(lake, &DataFile { deletes: vec![d.clone()], ..f }).await?.into_iter().filter_map(|i| all.get(i as usize).copied()));
    }
    removed.extend(c.removed.iter().filter(|p| here(p)).cloned());
    deleted.extend(c.deleted.iter().filter(|d| here(&d.0)).cloned());
    if ids.is_empty() {
        return Ok((removed, deleted));
    }
    ids.sort_unstable();
    ids.dedup();
    let range = |f: &DataFile| crate::bounds::Ranged::longs(f, crate::text::ROW_ID);
    let mut found = 0;
    for f in live.iter().filter(|f| range(f).is_none_or(|(lo, hi)| lo <= ids[ids.len() - 1] && ids[0] <= hi)) {
        let gone: std::collections::HashSet<u64> = deleted_rows(lake, f).await?.into_iter().collect();
        let all = crate::tier::ids_of(lake, meta, f).await?;
        let at: Vec<u64> = (0..all.len() as u64).filter(|i| !gone.contains(i) && ids.binary_search(&all[*i as usize]).is_ok()).collect();
        if at.is_empty() {
            continue;
        }
        found += at.len();
        let (path, rows, bytes) = crate::tier::write_positions(lake, meta.folder(table), at.iter().map(|i| (lake.full(&f.path), *i)).collect()).await?;
        deleted.push((f.path.clone(), Delete::Positions { path, file: lake.full(&f.path), rows, bytes }, at.len() as u64));
    }
    ensure!(found == ids.len(), "{}: {} of the rows it changes were changed since the writer read it", CONFLICT, ids.len() - found);
    Ok((removed, deleted))
}

/// Rows of the table's files deleted by position (merge-on-read: ADR-029 §4): each file named,
/// sealed ones too (their manifests unsealed), takes its deletes, and must be the table's now (else
/// the writer read an older table: 409). The files as they were, with the deletes each took.
async fn mark(lake: &Lake, table: &str, meta: &mut TableMeta, deleted: &[(String, crate::scan::Delete, u64)]) -> Result<Vec<(DataFile, Vec<crate::scan::Delete>)>> {
    if deleted.is_empty() {
        return Ok(vec![]);
    }
    let named: std::collections::BTreeSet<&str> = deleted.iter().map(|d| d.0.as_str()).collect();
    let list = crate::manifest::list(lake, meta).await?;
    let mut sealed = vec![];
    for (i, m) in list.iter().enumerate() {
        if crate::manifest::files(lake, m).await?.iter().any(|f| named.contains(f.path.as_str())) {
            sealed.push(i);
        }
    }
    crate::manifest::unseal(lake, table, meta, list, &sealed).await?;
    let missing: Vec<&&str> = named.iter().filter(|p| !meta.files.iter().any(|f| f.path == **p)).collect();
    ensure!(missing.is_empty(), "{}: {} is no longer {table}'s (merged or removed since the writer read it)", CONFLICT, missing[0]);
    let mut out = vec![];
    for f in meta.files.iter_mut().filter(|f| named.contains(f.path.as_str())) {
        let before = f.clone();
        let mine: Vec<&(String, crate::scan::Delete, u64)> = deleted.iter().filter(|d| d.0 == f.path).collect();
        for (_, d, n) in &mine {
            f.deletes.push(d.clone());
            f.deleted += n;
        }
        out.push((before, mine.iter().map(|d| d.1.clone()).collect()));
    }
    Ok(out)
}

/// The data files an Iceberg position-delete file names (its `file_path` column: each file's name as
/// the table's metadata gives it), and how many of each one's rows it deletes.
pub async fn named(lake: &Lake, path: &str) -> Result<Vec<(String, u64)>> {
    use datafusion::arrow::array::AsArray;
    let ctx = lake.session();
    let sql = "SELECT file_path AS f, count(DISTINCT pos) AS n FROM d GROUP BY 1";
    ctx.register_parquet("d", crate::scan::as_url(&lake.full(path)), Default::default()).await?;
    let mut out = vec![];
    for b in ctx.sql(sql).await?.collect().await? {
        let f = datafusion::arrow::compute::cast(b.column(0), &DataType::Utf8)?;
        let (f, n) = (f.as_string::<i32>(), b.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>());
        out.extend((0..b.num_rows()).map(|i| (f.value(i).to_string(), n.value(i) as u64)));
    }
    Ok(out)
}

/// The table's files `removed` out of it, sealed ones too (their manifests unsealed), to go after
/// the retention period as merged files do; every one must be the table's now, or the writer read
/// an older table (409). Their records, as they were.
async fn take_out(lake: &Lake, table: &str, meta: &mut TableMeta, removed: &[String]) -> Result<Vec<DataFile>> {
    if removed.is_empty() {
        return Ok(vec![]);
    }
    let list = crate::manifest::list(lake, meta).await?;
    let mut sealed = vec![];
    for (i, m) in list.iter().enumerate() {
        if crate::manifest::files(lake, m).await?.iter().any(|f| removed.contains(&f.path)) {
            sealed.push(i);
        }
    }
    crate::manifest::unseal(lake, table, meta, list, &sealed).await?;
    let gone: Vec<&String> = removed.iter().filter(|p| !meta.files.iter().any(|f| f.path == **p)).collect();
    ensure!(gone.is_empty(), "{}: {} is no longer {table}'s (merged or removed since the writer read it)", CONFLICT, gone[0]);
    let out: Vec<DataFile> = meta.files.iter().filter(|f| removed.contains(&f.path)).cloned().collect();
    meta.files.retain(|f| !removed.contains(&f.path));
    meta.discard(&out);
    Ok(out)
}

/// Does the table hold rows another engine couldn't have read in its last published version:
/// rows in the log (or changes to its rows) not yet in its files? (A change that removes files is
/// made against the table as Pondra has it: ADR-029 §3.)
pub async fn stale(lake: &Lake, table: &str) -> Result<bool> {
    let meta: TableMeta = lake.cat.get(&table_key(table)).await?.context("no table")?;
    let deleted = crate::sys::deleted(table);
    // (each from its own mark: an idle table's stays where it was, `tier::expire`)
    let dmark = lake.cat.get::<TableMeta>(&table_key(&deleted)).await?.map(|d| d.tiered);
    let mark = |t: &str| Some(if t == table { meta.tiered } else if t == deleted { dmark.unwrap_or(meta.tiered) } else { u64::MAX });
    let waiting = crate::tier::waiting(lake, meta.tiered.min(dmark.unwrap_or(meta.tiered)), None, mark).await?;
    let changes = crate::tier::unpurged(lake, table, &meta).await?; // (tombstones in files, not yet purged)
    Ok(waiting.get(table).is_some_and(|n| *n > 0) || waiting.get(&deleted).is_some_and(|n| *n > 0) || changes)
}

/// Files that don't hold their rows' system columns, with the lineage that gives them: ids from
/// this node's block (the commit that records them completes it: `log::stamp_file`). Another
/// engine's files, and Pondra's own bulk writes' (`ours`): the commit that lands their rows is their `_version`, so a reader who
/// has read up to a commit finds every later one's (invariant 688). One of those that holds them, a node's from before 0.91,
/// which stamped its rows with a number it took as it began, has a lineage in their place.
async fn with_ids(lake: &Lake, seq: &crate::log::Sequencer, files: &[DataFile], ours: bool) -> Result<Vec<DataFile>> {
    let mut out = vec![];
    for f in files {
        if (f.sys && !ours) || f.lineage.is_some() {
            out.push(f.clone());
            continue;
        }
        let first = loop {
            if let Some(first) = lake.ids.take(f.rows) {
                break first;
            }
            lake.ids.refill(seq.block().await?);
        };
        out.push(DataFile { sys: false, lineage: Some(Lineage { first, version: 0, ms: 0, ours }), ..f.clone() });
    }
    Ok(out)
}
