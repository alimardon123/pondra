//! UNIQUE, PRIMARY KEY and FOREIGN KEY as a table declares them (ADR-057). A UNIQUE constraint is
//! kept: every write to its table is checked on the leader, under the lake's lock, against the
//! rows the table holds then, so two writers can never both add one value. Said NOT ENFORCED, a
//! UNIQUE and a PRIMARY KEY (which then makes no key: the table takes rows as they come) are facts
//! about the data, kept for the tools that read them (`pg_constraint`, `information_schema`, `SHOW
//! CREATE`), never checked. A FOREIGN KEY is a link: each write's new rows are checked against its
//! parent (`rules::links`), which is found when it is made (`link_to`). Said NOT ENFORCED, they are
//! counted, left out (ON VIOLATION DROP ROW) or refused (ON VIOLATION FAIL) at that write alone. Not
//! said so, Pondra enforces it (ADR-100): its rows are refused, and so is a change that takes away a
//! parent's key one of them names (`links`).
//!
//! Every loading door (appends, Flight, `COPY`, Kafka) takes such a table's rows the same way: `queue`
//! sends them to the leader, which checks them under the lake's lock and commits them as one change
//! (`leader`), once per (producer, seq), as a retry of a committed batch is answered without a check.
//!
//! A table's key (an enforced PRIMARY KEY) is checked for a plain SQL INSERT and for a transaction's
//! changes at COMMIT: a key the table holds is refused, as Postgres does. A plain INSERT is checked on
//! the node that takes it, under the row locks of its keys (`txn::insert_as`), so two nodes inserting
//! one new key at once wait for each other and the second is refused. A change keeps the keys it
//! replaces or deletes, so an UPDATE or an upsert of a key still replaces its row, and the loading
//! doors keep doing so, which is what a keyed stream is.
use crate::codes::About;
use crate::text::quoted;
use crate::log::{Ack, Append, Outcome, Sequencer, Src, Stands, To, WorkedBy};
use crate::rules::keys::{duplicated, once, shown, twice, violated};
use crate::store::{table_key, Lake, TableMeta};
use crate::write::Stmt;
use anyhow::{bail, ensure, Result};
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::sync::Arc;

pub use crate::rules::keys::absent;
// (the statement-side parts: `rules/create.rs`)
pub use crate::rules::create::{informational, of, Constraint, Kind};
use crate::rules::create::name_taken;
pub use crate::rules::OnViolation;

/// Does `check` have to see this write? Every write to a table with an enforced UNIQUE does; a plain
/// INSERT does too when its table's key is checked (`key_checked`). Loaders and views pass `plain` false.
pub fn needs_check(meta: &TableMeta, plain: bool) -> bool { meta.enforced() || (plain && meta.key_checked()) }

/// Refused at a door that writes rows without the leader's check: another engine's file commit into
/// a table with an enforced UNIQUE (`adopt.rs`). The loading doors take such rows through `queue`,
/// checked on the leader, and SQL through the change path.
pub fn door(meta: &TableMeta, table: &str) -> Result<()> {
    match meta.constraints.iter().find(|c| c.enforced) {
        Some(c) => {
            let cols = c.columns.iter().map(|s| meta.name_of(s)).collect::<Vec<_>>().join(", ");
            let kind = if c.kind == Kind::ForeignKey { "FOREIGN KEY" } else { "UNIQUE" };
            bail!("{table} has {kind} ({cols}): it takes rows through SQL's INSERT, UPDATE and MERGE, which check them on the leader")
        }
        None => Ok(()),
    }
}

// ---------------------------------------------------------------- the check

/// Leader, under the lake's lock: refuse a change of `table` whose `new` rows (SQL's names; an
/// updated row keeps its `_row_id`) would give an enforced UNIQUE's columns a value twice, among
/// themselves or with a row the table keeps (every row but the `old` ones it replaces, and, in a
/// keyed table, the rows of the keys it writes). NULLs are distinct, as in Postgres.
///
/// `plain`: the rows are a plain INSERT's. Then a keyed table's key must be new: two rows of one key
/// are refused, and so is a key a live row of the table holds (`key_checked`). Nothing is replaced,
/// so the rows of the keys they give stay. `shaped`: the new rows are a plain INSERT's that `rules::shape` made for
/// this table (`How::Insert`), so no two of them give one key, and that test isn't made again.
pub async fn check(lake: &Lake, table: &str, meta: &TableMeta, old: Option<&RecordBatch>, new: Option<&RecordBatch>, plain: bool, shaped: bool) -> Result<()> {
    let Some(new) = new.filter(|n| n.num_rows() > 0) else { return Ok(()) };
    let named = meta.logical_ref();
    if plain && meta.key_checked() {
        key_check(lake, table, meta, old, new, shaped).await?;
    }
    for c in named.constraints.iter().filter(|c| c.is_checked_unique()) {
        let new = &*crate::over::rows(&named, new, &c.columns)?;
        if let Some(key) = twice(new, &c.columns, &named.key)? {
            return Err(violated(table, &c.name, &c.columns, key));
        }
        if keeps(&named, c, old, new)? {
            continue;
        }
        if let Some(key) = kept(lake, table, meta, &c.columns, old, new, plain).await? {
            return Err(violated(table, &c.name, &c.columns, key));
        }
    }
    Ok(())
}

/// May the `new` rows, in the place of the `old`, give a UNIQUE of their table (`named`: by SQL's names) a value it hadn't? `check` reads
/// the table for a row that has it, so a COMMIT of such rows waits for those on their way to it.
pub(crate) fn gives(named: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<bool> {
    let one = |of: &[RecordBatch]| of.first().map(|b| datafusion::arrow::compute::concat_batches(&b.schema(), of)).transpose();
    let (old, new) = (one(old)?, one(new)?);
    let Some(new) = new.filter(|n| n.num_rows() > 0) else { return Ok(false) };
    for c in named.constraints.iter().filter(|c| c.is_checked_unique()) {
        if !keeps(named, c, old.as_ref(), &new)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Does each of the `new` rows have the value of UNIQUE `c` that its own `old` version (by `_row_id`) has? It was that row's alone, so
/// the table has no other to look for: most UPDATEs leave a UNIQUE as it is, or set it to what it was, as an ORM that writes every
/// column does. A query a change costs more than all the rest of it.
fn keeps(named: &TableMeta, c: &Constraint, old: Option<&RecordBatch>, new: &RecordBatch) -> Result<bool> {
    use datafusion::arrow::{array::ArrayRef, compute::cast, datatypes::DataType, row::{RowConverter, SortField}};
    let read = |b: &RecordBatch| crate::over::reads(c).iter().all(|n| b.column_by_name(n).is_some());
    let Some(old) = old.filter(|o| o.num_rows() > 0 && read(o) && read(new)) else { return Ok(false) };
    let (old, new, columns) = (crate::over::rows(named, old, &c.columns)?, crate::over::rows(named, new, &c.columns)?, &c.columns);
    // (a scan's texts may be views where a statement's are not: read as one type)
    let one = |c: &ArrayRef| if c.data_type().is_string() { cast(c, &DataType::Utf8View).ok() } else { Some(c.clone()) };
    let of = |b: &RecordBatch| [crate::text::ROW_ID].into_iter().chain(columns.iter().map(String::as_str)).map(|c| b.column_by_name(c).and_then(one)).collect::<Option<Vec<_>>>();
    let (Some(had), Some(have)) = (of(&old), of(&new)) else { return Ok(false) };
    if had.iter().zip(&have).any(|(a, b)| a.data_type() != b.data_type()) {
        return Ok(false);
    }
    let rows = RowConverter::new(have.iter().map(|c| SortField::new(c.data_type().clone())).collect())?;
    let (had, have) = (rows.convert_columns(&had)?, rows.convert_columns(&have)?);
    let had: std::collections::HashSet<_> = had.iter().collect();
    Ok(have.iter().all(|row| had.contains(&row)))
}

/// The primary key's columns in SQL's names, as `logical` gives them.
fn sql_key(meta: &TableMeta) -> Vec<String> { meta.key.iter().map(|c| meta.name_of(c).to_string()).collect() }

/// The PRIMARY KEY of a plain INSERT, or of a transaction's changes at COMMIT (`check`, `txn.rs`):
/// two new rows of one key are refused, and so is a new key a live row of the table holds (`held`).
/// A new row whose key one of the `old` rows had is no new key (an UPDATE keeps its key, a swap moves
/// two keys between rows, a key the change deletes is free), so it is not looked up. Every new row
/// still counts for the first test. `meta` is the table as it is stored; `new` and `old` are in SQL's
/// column names. The table is read as this node has it now. `shaped`: as `check`'s.
pub async fn key_check(lake: &Lake, table: &str, meta: &TableMeta, old: Option<&RecordBatch>, new: &RecordBatch, shaped: bool) -> Result<()> {
    let kept: Vec<Option<bool>> = match old.filter(|o| o.num_rows() > 0) {
        None => vec![None; new.num_rows()], // (a plain INSERT's: nothing taken away, and no key's text to make)
        Some(o) => {
            let key = sql_key(meta);
            let gone: std::collections::HashSet<String> = crate::txn::key_texts(o, &key)?.into_iter().collect();
            crate::txn::key_texts(new, &key)?.iter().map(|k| gone.contains(k).then_some(false)).collect()
        }
    };
    key_check_over(lake, table, meta, new, &kept, shaped).await
}

/// A change's new rows of one key are refused as a plain INSERT's are (`once`). `change::run` calls it for a MERGE whose
/// inserts match on the key alone: those are not looked up, so this is their only check.
pub fn distinct_keys(meta: &TableMeta, table: &str, new: &[RecordBatch]) -> Result<()> {
    let rows: Vec<&RecordBatch> = new.iter().filter(|b| b.num_rows() > 0).collect();
    let Some(first) = rows.first() else { return Ok(()) };
    let schema = first.schema(); // (an update's rows carry their ids and an insert's don't: conformed to one schema)
    let all = datafusion::arrow::compute::concat_batches(&schema, &rows.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?)?;
    let key = sql_key(meta);
    once(table, &meta.key_name, &key, &all)
}

/// `key_check`, told what the writer kept of the table for each new row's key (`kept`, as `txn::ByKey::kept` answers): Some(true) a
/// row it keeps holds the key (refused), Some(false) it took the table's row of it away (free), None neither (looked up in the table
/// as this node has it now, `held`). A plain INSERT in a transaction is checked this way at its statement, as Postgres checks it,
/// so a SAVEPOINT can roll the refusal back. Under READ COMMITTED its keys are its locks by then, so a key another transaction
/// committed while it waited is held; COMMIT checks every key again either way.
///
/// `shaped`: `new` are rows `rules::shape` made for a plain INSERT (`How::Insert`): no two of them give one key, so that test
/// isn't made again.
pub async fn key_check_over(lake: &Lake, table: &str, meta: &TableMeta, new: &RecordBatch, kept: &[Option<bool>], shaped: bool) -> Result<()> {
    let key = sql_key(meta);
    // (rows `rules::shape` made for a plain INSERT give no key twice: it looked, its step 8)
    if !shaped {
        once(table, &meta.key_name, &key, new)?;
    }
    let refused = |held: String| violated(table, &meta.key_called(table), &key, held);
    let columns = key.iter().map(|c| new.column_by_name(c).cloned().ok_or_else(|| anyhow::anyhow!("no column {c}"))).collect::<Result<Vec<_>>>()?;
    if let Some(i) = kept.iter().position(|k| *k == Some(true)) {
        return Err(refused(shown(&columns, i)));
    }
    // (the key columns, in the table's key order, of the rows whose key is neither: one row per key by now, `twice`)
    let all = RecordBatch::try_from_iter(key.iter().map(String::as_str).zip(columns))?;
    let fresh = datafusion::arrow::compute::filter_record_batch(&all, &datafusion::arrow::array::BooleanArray::from(kept.iter().map(|k| Some(k.is_none())).collect::<Vec<_>>()))?;
    if fresh.num_rows() > 0 {
        if let Some(found) = held(lake, table, meta, &fresh).await? {
            return Err(refused(found));
        }
    }
    Ok(())
}

/// Is one of these keys (`keys`: the key columns in the table's key order, named as SQL names them, one
/// row per key) held by a live row of `table`, as this node has it now? A deleted key is free. A table
/// without `order` and a batch's keys of types the point lookup reads (integers, text: `serve::batched`) are one
/// batched lookup (`serve::held_many`, on the stored `meta`: the log tail, then the files by their key
/// ranges); more keys, or an `order` table (its lookups go through SQL: invariant 79), are one query, the
/// keys as a table of their own, so the files' key ranges prune. Returns the first key held, as Postgres's
/// DETAIL writes it.
pub async fn held(lake: &Lake, table: &str, meta: &TableMeta, keys: &RecordBatch) -> Result<Option<String>> {
    if crate::serve::batched(meta, keys.num_rows()) {
        // (the first key held, in order, is the one named, as the keys' one-by-one lookups named it; 12-08 audit L6)
        let stored = crate::txn::stored_as(lake, table);
        let held = crate::serve::held_many(lake, stored.as_deref().unwrap_or(table), meta, keys.columns()).await?;
        return Ok(held.iter().position(|h| *h).map(|i| shown(keys.columns(), i)));
    }
    // (a COMMIT's entry may call a column otherwise than the lake it reads does: `lake_names`)
    let names: Vec<String> = keys.schema().fields().iter().map(|f| f.name().clone()).collect();
    let Some(now) = read_as(lake, table, meta).await? else { return Ok(None) };
    let Some(on) = on_there(&now, meta, &names)? else { return Ok(None) };
    let found = holders(lake, table, &meta.typed_rows(keys.clone())?, lake.visible(), &on, " LIMIT 1").await?;
    Ok(found.first().map(|i| shown(keys.columns(), *i)))
}

/// The entry a query reads `table` by here, when it is the table `stored` is: a session's transaction's own at its statement, the lake's
/// at COMMIT, which may call a column by the name it had. None: there is none under that name, or another table (this commit
/// makes the table, so no row of it is there yet).
async fn read_as(lake: &Lake, table: &str, stored: &TableMeta) -> Result<Option<Arc<TableMeta>>> {
    Ok(crate::links::entry(lake, table).await?.filter(|now| now.itself(table) == stored.itself(table)))
}

/// What `now` (`read_as`) calls the columns `sql` (SQL's names, as `stored` has them): a column a transaction renamed has its old name
/// in the lake until COMMIT is in. None when it hasn't one of them: added in this transaction, so no row there holds a value of it.
fn lake_names(now: &TableMeta, stored: &TableMeta, sql: &[String]) -> Result<Option<Vec<String>>> {
    let mut names = vec![];
    for c in sql {
        let s = stored.stored(c).ok_or_else(|| anyhow::anyhow!("no column {c}"))?;
        if !now.live().any(|(x, _, _)| x == s) {
            return Ok(None);
        }
        names.push(now.name_of(s).to_string());
    }
    Ok(Some(names))
}

/// The ON that joins a row `t` of the table as `now` has it to a row `n` of `columns` (`lake_names`'; a UNIQUE's computed ones too).
fn on_there(now: &TableMeta, stored: &TableMeta, columns: &[String]) -> Result<Option<String>> {
    crate::over::on(columns, &|c| Ok(lake_names(now, stored, &[c.to_string()])?.map(|n| format!("t.{}", quoted(&n[0])))), None)
}

/// `keys` (one row per key, its columns as SQL names them) with each column marked as the type `table` holds it as
/// (`TableMeta::typed_rows`), so a text key compares as the table's rows are read: a jsonb by its value. The keys as they are
/// when none is text.
async fn typed_keys(lake: &Lake, table: &str, keys: RecordBatch) -> Result<RecordBatch> {
    if !keys.schema().fields().iter().any(|f| f.data_type().is_string()) {
        return Ok(keys);
    }
    let stored = crate::txn::stored_as(lake, table);
    match lake.cat.meta(&table_key(stored.as_deref().unwrap_or(table))).await? {
        Some(meta) => meta.typed_rows(keys),
        None => Ok(keys),
    }
}

/// Which rows of `values` (a FOREIGN KEY's, one per key, its columns named as `on`, the parent's SQL names, none NULL) a live
/// row of `table` (its entry `meta`) holds now. Where `on` is the table's PRIMARY KEY in its order, `serve::batched`, and each column
/// an integer or text (a FOREIGN KEY may join a DOUBLE or a DECIMAL child column to an integer parent key: a cast would truncate
/// 5.7 to 5 and call it held, where `=` refuses it; those take `held_of`), one batched lookup, as a key's check is (`held`): a
/// one-row write asks no query. Else one query (`held_of`, with its `own`).
pub async fn held_now(lake: &Lake, table: &str, meta: &TableMeta, values: &RecordBatch, on: &[String], own: bool) -> Result<datafusion::arrow::array::BooleanArray> {
    use datafusion::arrow::datatypes::DataType::{Int16, Int32, Int64, Int8, LargeUtf8, UInt16, UInt32, UInt64, UInt8, Utf8, Utf8View};
    let plain = |c: &str| values.column_by_name(c).is_some_and(|a| matches!(a.data_type(), Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Utf8 | LargeUtf8 | Utf8View));
    if !(crate::serve::batched(meta, values.num_rows()) && sql_key(meta) == on && on.iter().all(|c| plain(c.as_str()))) {
        return held_of(lake, table, values, on, lake.visible(), own).await;
    }
    let keys = RecordBatch::try_from_iter(on.iter().map(|c| Ok((c.as_str(), values.column_by_name(c).cloned().ok_or_else(|| anyhow::anyhow!("no column {c}"))?))).collect::<Result<Vec<_>>>()?)?;
    let stored = crate::txn::stored_as(lake, table);
    // (a key with a NULL in it is held by none: `held_many` finds no such key)
    let held = crate::serve::held_many(lake, stored.as_deref().unwrap_or(table), meta, keys.columns()).await?;
    Ok(datafusion::arrow::array::BooleanArray::from(held))
}

/// Which rows of `rows` a live row of `table` holds the `on` columns of (as SQL names them), as of `upto`: an upsert's whose
/// writer a filter on the table's rows holds asks it of the rows its MERGE inserts, whose keys no row it reads holds
/// (`change::merge`). A row NULL in one of them is held by none: NULLs never conflict. `own`: the rows are made for the table
/// itself, each value of its column's type, so its read is narrowed to them where they are few (`change::narrowed`).
pub async fn held_of(lake: &Lake, table: &str, rows: &RecordBatch, on: &[String], upto: u64, own: bool) -> Result<datafusion::arrow::array::BooleanArray> {
    let columns = on.iter().map(|c| Ok((c.as_str(), rows.column_by_name(c).cloned().ok_or_else(|| anyhow::anyhow!("no column {c}"))?))).collect::<Result<Vec<_>>>()?;
    if columns.iter().any(|(_, c)| c.null_count() == c.len()) {
        return Ok(datafusion::arrow::array::BooleanArray::from(vec![false; rows.num_rows()])); // (no row, or each is NULL there)
    }
    let keys = typed_keys(lake, table, RecordBatch::try_from_iter(columns)?).await?;
    let near = own.then(|| crate::change::narrowed(&keys, on, "t")).flatten().map(|near| format!(" AND {near}")).unwrap_or_default();
    let on = crate::over::on(on, &|c| Ok(Some(format!("t.{}", quoted(c)))), None)?.unwrap_or_default();
    // (a row with a NULL is held by none: `=` matches none)
    let mut held = vec![false; keys.num_rows()];
    holders(lake, table, &keys, upto, &(on + &near), "").await?.into_iter().for_each(|i| held[i] = true);
    Ok(datafusion::arrow::array::BooleanArray::from(held))
}

/// The session a check reads `sql` in, as of commit `at`: every row, granted or not, the node's own scope (a key's or a
/// constraint's check, the leader's and an ADD's, and the rows an ALTER writes again, `replace::copy_rows`), which no caller's
/// grant may narrow and no temporary table or view of the caller's may stand before (`temp::aside`). `sql` is Pondra's own text,
/// read as Pondra's SQL, where `"a"` is a column.
pub(crate) async fn every_row(lake: &Lake, sql: &str, at: u64) -> Result<datafusion::prelude::SessionContext> {
    crate::temp::aside(crate::query::session_for(lake, sql, "", Some(at), &checks())).await
}

/// The scope a check reads the lake in: the node's own.
fn checks() -> crate::rights::Scope { crate::auth::Principal::node().scope }

/// Whether `table`, whose entry `stored` has a SEQUENCE BY, holds as of `upto` a newer record by that order for the key of one of
/// `rows` (SQL's names): a row, or the mark of a deleted one, which no read shows and every later row of the key is held against.
pub(crate) async fn newer_there(lake: &Lake, table: &str, stored: &TableMeta, rows: &RecordBatch, upto: u64) -> Result<bool> {
    let Some(order) = &stored.order else { return Ok(false) };
    let asked = stored.key.iter().chain([order]).map(|c| {
        let given = rows.column_by_name(stored.name_of(c)).cloned();
        Ok((c.as_str(), given.ok_or_else(|| anyhow::anyhow!("no column {c}"))?, true))
    }).collect::<Result<Vec<_>>>()?;
    let ctx = lake.session();
    ctx.register_batch("__pondra_rows", RecordBatch::try_from_iter_with_nullable(asked)?)?;
    let named = crate::txn::stored_as(lake, table);
    ctx.register_table("__pondra_held", crate::query::raw(lake, &ctx, named.as_deref().unwrap_or(table), stored, Some(upto), false, &checks()).await?.into_view())?;
    let on = stored.key.iter().map(|c| format!("t.{0} = n.{0}", quoted(c))).collect::<Vec<_>>().join(" AND ");
    let o = quoted(order);
    let sql = format!("SELECT 1 FROM __pondra_held AS t JOIN __pondra_rows AS n ON {on} AND (t.{o} > n.{o} OR n.{o} IS NULL AND t.{o} IS NOT NULL) LIMIT 1");
    Ok(crate::engine::sql(&ctx, &sql).await?.collect().await?.iter().any(|b| b.num_rows() > 0))
}

/// `sql`'s one count (its first column, a count(*)) as the node reads it as of `at` (`every_row`): 0 with no row.
pub(crate) async fn counted(lake: &Lake, sql: &str, at: u64) -> Result<u64> { Ok(count_of(&run(lake, sql, at, &[]).await?)) }

/// The count `counted` reads out of `found`: its first column, of the first row (0 with none).
fn count_of(found: &[RecordBatch]) -> u64 { found.first().and_then(|b| b.column(0).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().map(|a| a.value(0) as u64)).unwrap_or(0) }

/// `sql`'s rows as the node reads them as of `at` (`every_row`), with `batches` registered for it to read, in the node's time zone
/// (`set::of_node`): a CHECK asks of the rows there what it asks of each one written later.
async fn run(lake: &Lake, sql: &str, at: u64, batches: &[(String, RecordBatch)]) -> Result<Vec<RecordBatch>> {
    crate::set::of_node(async {
        let ctx = every_row(lake, sql, at).await?;
        for (name, b) in batches {
            ctx.register_batch(name, b.clone())?;
        }
        Ok(crate::engine::sql(&ctx, sql).await?.collect().await?)
    })
    .await
}

/// How many of `object`'s rows as of `at` break the key fact `c` (its columns as SQL names them: a table's entry gives
/// them by `Constraint::named`, a link's after `link_to` has them), counted as the node (`every_row`: every row, granted
/// or not; a view's object reads the view's own rows). A FOREIGN KEY's: the rows whose key no row of its parent holds,
/// a key with a NULL in it held (as a write's check holds it, `rules::links::check`), but with MATCH FULL only an
/// all-NULL key held. A UNIQUE's: the rows past each key's first, a key with a NULL in it passed over (it equals no
/// other); a PRIMARY KEY's the same, and every row with a NULL in its key (the key says NOT NULL too). None: not counted
/// (a fact with no columns), never read as "0 rows".
pub async fn violations(lake: &Lake, object: &str, c: &Constraint, at: u64) -> Result<Option<u64>> {
    match c.kind {
        Kind::Unique | Kind::PrimaryKey => {
            if c.columns.is_empty() {
                return Ok(None);
            }
            let cols = c.columns.iter().map(|k| quoted(k)).collect::<Vec<_>>().join(", ");
            let given = c.columns.iter().map(|k| format!("{} IS NOT NULL", quoted(k))).collect::<Vec<_>>().join(" AND ");
            let t = crate::write::sql_name(object);
            // (one pass: each key's rows, less its first; a PRIMARY KEY's keys with a NULL in them all theirs)
            let sql = match c.kind {
                Kind::PrimaryKey => format!("SELECT CAST(coalesce(sum(CASE WHEN g THEN n - 1 ELSE n END), 0) AS BIGINT) AS n FROM (SELECT {given} AS g, count(*) AS n FROM {t} GROUP BY {cols}) AS d"),
                _ => format!("SELECT CAST(coalesce(sum(n - 1), 0) AS BIGINT) AS n FROM (SELECT count(*) AS n FROM {t} WHERE {given} GROUP BY {cols}) AS d"),
            };
            Ok(Some(counted(lake, &sql, at).await?))
        }
        Kind::ForeignKey => {
            let Some((parent, keys)) = &c.references else { return Ok(None) };
            if keys.is_empty() || keys.len() != c.columns.len() {
                return Ok(None);
            }
            // (a key with some NULL never equals a parent row, so the join keeps it: MATCH SIMPLE counts the rows whose key has none NULL.
            // A join, never a subquery's WHERE: there `c.x` would be read in the parent alone first, as the field `x` of its column `c`)
            let given = c.columns.iter().map(|k| format!("c.{} IS NOT NULL", quoted(k))).collect::<Vec<_>>().join(if c.full { " OR " } else { " AND " });
            let same = c.columns.iter().zip(keys).map(|(k, p)| format!("p.{} = c.{}", quoted(p), quoted(k))).collect::<Vec<_>>().join(" AND ");
            let sql = format!("SELECT count(*) AS n FROM {} AS c LEFT ANTI JOIN {} AS p ON {same} WHERE ({given})", crate::write::sql_name(object), crate::write::sql_name(parent));
            Ok(Some(counted(lake, &sql, at).await?))
        }
    }
}

/// Which of `keys` (columns as SQL names them, one row per key, marked as the table holds them: `typed_keys`) a row of `table` holds as
/// of `upto`, by their places, in no order, one for each row that does. One query, the keys as a table of their own, so the files'
/// key ranges prune; `on` is what it asks of a row `t` of the table and a key `n` (`over::on`), `limit`
/// ends it. The leader's check: every row, granted or not.
async fn holders(lake: &Lake, table: &str, keys: &RecordBatch, upto: u64, on: &str, limit: &str) -> Result<Vec<usize>> {
    use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
    const AT: &str = "__pondra_at"; // (a key's place, so no key's value is read back and looked for again)
    let sql = format!("SELECT n.{AT} FROM {} AS t JOIN __pondra_keys AS n ON {on}{limit}", crate::write::sql_name(table));
    let ctx = every_row(lake, &sql, upto).await?;
    let fields: Vec<_> = keys.schema().fields().iter().cloned().chain([Arc::new(Field::new(AT, DataType::Int64, false))]).collect();
    let at = Arc::new(Int64Array::from_iter_values(0..keys.num_rows() as i64)) as ArrayRef;
    ctx.register_batch("__pondra_keys", RecordBatch::try_new(Arc::new(Schema::new(fields)), keys.columns().iter().cloned().chain([at]).collect())?)?;
    let found = crate::engine::sql(&ctx, &sql).await?.collect().await?;
    Ok(found.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().iter().map(|i| *i as usize)).collect())
}

/// A value of `columns` a new row gives that a row the table keeps has already. `plain`: the new rows
/// are a plain INSERT's, which replace no row of their keys, so those rows count too. The table's own
/// are read under the names its entry has there (`lake_names`).
async fn kept(lake: &Lake, table: &str, stored: &TableMeta, columns: &[String], old: Option<&RecordBatch>, new: &RecordBatch, plain: bool) -> Result<Option<String>> {
    let Some(now) = read_as(lake, table, stored).await? else { return Ok(None) };
    let Some(on) = on_there(&now, stored, columns)? else { return Ok(None) };
    let meta = stored.logical_ref();
    if let Some(found) = kept_at_hand(lake, table, &now, stored, columns, old, new, plain).await? {
        return Ok(found);
    }
    let given = columns.iter().map(|c| format!("n.{} IS NOT NULL", quoted(c))).collect::<Vec<_>>().join(" AND ");
    // (a key's new version replaces its row. A join, never a subquery's WHERE: there `t.id` would be read in the new rows alone first,
    // as the field `id` of a column the user named `t`)
    let replaced = match (meta.key.is_empty() || plain, lake_names(&now, stored, &meta.key)?) {
        (false, Some(key_cols)) => format!(" LEFT ANTI JOIN __pondra_new AS w ON {}", key_cols.iter().zip(&meta.key).map(|(l, k)| format!("w.{} = t.{}", quoted(k), quoted(l))).collect::<Vec<_>>().join(" AND ")),
        // (no key, a plain INSERT, or a key column the lake hasn't: no row there holds its value, so none is replaced)
        _ => String::new(),
    };
    let mut sql = format!("SELECT {} FROM {} AS t JOIN __pondra_new AS n ON {on}{replaced} WHERE {given}", columns.iter().enumerate().map(|(i, c)| format!("n.{} AS c{i}", quoted(c))).collect::<Vec<_>>().join(", "), crate::write::sql_name(table));
    if old.is_some_and(|o| o.num_rows() > 0) {
        sql += &format!(" AND t.{0} NOT IN (SELECT {0} FROM __pondra_old)", crate::text::ROW_ID); // (the rows the change replaces)
    }
    sql += " LIMIT 1";
    let ctx = every_row(lake, &sql, lake.visible()).await?; // (the leader's check: every row, granted or not)
    ctx.register_batch("__pondra_new", meta.typed_rows(new.clone())?)?; // (marked as the table holds them: a jsonb key by value, `holders`)
    if let Some(o) = old.filter(|o| o.num_rows() > 0) {
        let ids = o.column_by_name(crate::text::ROW_ID).cloned().ok_or_else(|| anyhow::anyhow!("the replaced rows carry no {}", crate::text::ROW_ID))?;
        ctx.register_batch("__pondra_old", RecordBatch::try_from_iter([(crate::text::ROW_ID, ids)])?)?;
    }
    let found = crate::engine::sql(&ctx, &sql).await?.collect().await?;
    Ok(found.iter().find(|b| b.num_rows() > 0).map(|b| shown(b.columns(), 0)))
}

/// `kept`'s answer for the few rows most statements give, looked for in the columns this node holds in memory (`by_column::holding`): a
/// query planned for each took longer than all else of an INSERT. `now`: the table as the lake has it. None: a query answers.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn kept_at_hand(lake: &Lake, table: &str, now: &TableMeta, stored: &TableMeta, columns: &[String], old: Option<&RecordBatch>, new: &RecordBatch, plain: bool) -> Result<Option<Option<String>>> {
    let (named, meta) = (now.logical_ref(), stored.logical_ref());
    let reads = meta.constraints.iter().find(|c| c.over.is_some() && c.columns == columns).map_or(columns, crate::over::reads);
    // (a table whose columns were renamed, or whose rows run out or are merged, is a query's to read too)
    if !crate::serve::pointable(now) || lake_names(now, stored, reads)?.as_deref() != Some(reads) {
        return Ok(None);
    }
    let now = named;
    if now.key.is_empty() || now.key != meta.key {
        return Ok(None);
    }
    let named = |b: &RecordBatch| RecordBatch::try_from_iter(columns.iter().map(|c| Ok((c.as_str(), b.column_by_name(c).cloned().ok_or_else(|| anyhow::anyhow!("no column {c}"))?))).collect::<Result<Vec<_>>>()?).map_err(anyhow::Error::from);
    let values = crate::txn::valued(&named(new)?)?; // (NULLs are distinct)
    if values.num_rows() == 0 {
        return Ok(Some(None));
    }
    let Some(asked) = crate::over::as_they_are(&values)? else { return Ok(None) };
    let stored = crate::txn::stored_as(lake, table);
    let Some(found) = crate::serve::by_column::holding(lake, stored.as_deref().unwrap_or(table), &now, &asked, reads).await? else { return Ok(None) };
    let found = crate::over::rows(&meta, &found, columns)?;
    let texts = |b: &RecordBatch, of: &[String]| crate::txn::key_texts(b, of);
    // (the rows the change replaces: its old ones, and those of the keys it writes, but for a plain INSERT)
    let mut replaced = std::collections::HashSet::new();
    for b in old.into_iter().chain((!plain).then_some(new)) {
        replaced.extend(texts(b, &meta.key)?);
    }
    // (a computed column that is NULL for a row found, whose WHERE it doesn't meet, holds no value: its text is another's)
    let holds = |i: usize, key: &String| crate::txn::has_each(&found, columns, i) && !replaced.contains(key);
    let held: std::collections::HashSet<String> = texts(&found, columns)?.into_iter().zip(texts(&found, &meta.key)?).enumerate().filter(|(i, (_, key))| holds(*i, key)).map(|(_, (value, _))| value).collect();
    let first = texts(&values, columns)?.iter().position(|value| held.contains(value)); // (the statement's first, as Postgres names it)
    Ok(Some(first.map(|i| shown(values.columns(), i))))
}

/// The first value `rows` give `columns` that a row of `table` holds, looked for as `kept_at_hand` does: a transaction asks it at the
/// statement (`txn::unique_values`). None: a query answers, as of a table that the transaction made or altered.
pub(crate) async fn held_at_hand(lake: &Lake, table: &str, stored: &TableMeta, columns: &[String], rows: &RecordBatch) -> Result<Option<Option<String>>> {
    match read_as(lake, table, stored).await? {
        Some(now) if crate::txn::own_in(lake, table).is_none() => kept_at_hand(lake, table, &now, stored, columns, None, rows, true).await,
        _ => Ok(None),
    }
}

// ---------------------------------------------------------------- ALTER TABLE … ADD / DROP CONSTRAINT

/// What `ALTER TABLE` does to a table's constraints.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Change {
    Add(Constraint, bool),      // SQL's column names; true: nothing if one of its name is there (`CREATE UNIQUE INDEX IF NOT EXISTS`)
    AddCheck(String, String),   // name, condition
    /// `ADD CHECK … NOT VALID`: kept, and every row written from then on meets it, but no row is looked at until `VALIDATE` (`apply`,
    /// `TableMeta::unproven`). Its own variant so that a leader from before refuses it by name, rather than looking at the rows as an
    /// `AddCheck` would. An empty name: named as an `AddRule` is (`named_check`).
    AddUnproven(String, String),
    /// `cascade`: with the FOREIGN KEYs that rest on it. A PRIMARY KEY's is read (`write::key_dropped`); any other's is taken apart before
    /// (`routines::unrested`).
    Drop { name: String, if_exists: bool, #[serde(default, skip_serializing_if = "std::ops::Not::not")] cascade: bool },
    /// A check named or not (an empty name: named here, among the table's, `rules::check_name`): a plain CHECK given no
    /// name, or one that keeps (EXPECT) or leaves out (ON VIOLATION DROP ROW) a row, which `rules::create::listed` reads.
    AddRule(crate::rules::Expect),
    Rename { name: String, to: String }, // any of the table's, its key too
    /// `VALIDATE CONSTRAINT k`: a NOT VALID FOREIGN KEY's rows proved, so each write from then on needs no look (`apply`).
    /// `met`: the id of the key whose rows were proved before the lake's lock (`proved_first`); a sender's is never read.
    Validate {
        name: String,
        #[serde(skip)]
        met: Option<String>,
    },
    /// `ALTER CONSTRAINT k [NOT] DEFERRABLE … | [NOT] ENFORCED` of a FOREIGN KEY: how it is checked (`apply`). None: as it is.
    Alter { name: String, defer: Option<crate::table_record::Defer>, enforced: Option<bool> },
}

/// `ALTER TABLE t ADD [CONSTRAINT n] UNIQUE (…) | CHECK (…) | … NOT ENFORCED`, `ALTER TABLE t RENAME CONSTRAINT a TO b`, `ALTER TABLE t DROP
/// CONSTRAINT [IF EXISTS] n` as a change; None for any other ALTER TABLE (an enforced PRIMARY KEY is `write::Stmt::AddKey`).
pub fn change(op: &ast::AlterTableOperation, table: &str) -> Option<Result<Change>> {
    let table = table.rsplit('.').next().unwrap_or(table);
    Some(match op {
        // (NOT VALID: kept unproven, its rows looked at by VALIDATE alone, as a FOREIGN KEY's is: `AddUnproven`)
        ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::Check(k), not_valid } => crate::rules::create::check_enforced(k).map(|()| match (&k.name, *not_valid) {
            (Some(n), false) => Change::AddCheck(crate::text::ident(n), crate::text::print(&k.expr)),
            (Some(n), true) => Change::AddUnproven(crate::text::ident(n), crate::text::print(&k.expr)),
            (None, true) => Change::AddUnproven(String::new(), crate::text::print(&k.expr)), // (named by its leader, as the next arm)
            (None, false) => Change::AddRule(crate::rules::Expect { name: String::new(), check: crate::text::print(&k.expr), on: crate::rules::OnViolation::Fail, id: String::new() }), // (named by its leader, past the names taken)
        }),
        // (a FOREIGN KEY added here is a link, Keep unless `write::parse` gives its ON VIOLATION)
        // (NOT VALID: a FOREIGN KEY Pondra enforces is kept unproven, its rows not yet looked at: `apply` keeps it so, and VALIDATE proves it)
        ast::AlterTableOperation::AddConstraint { constraint, not_valid } => match of(constraint, table, Some(&[])) {
            Ok(Some(mut c)) => {
                c.held.unproven = *not_valid && c.enforced && c.kind == Kind::ForeignKey;
                if c.is_checked_unique() && matches!(constraint, ast::TableConstraint::Unique(u) if u.name.is_none()) {
                    c.name.clear(); // (named where the relations' names are known: `unique_named`)
                }
                Ok(Change::Add(c, false))
            }
            Ok(None) => Err(anyhow::anyhow!("ALTER TABLE … ADD {constraint}: tables take PRIMARY KEY, UNIQUE, CHECK and FOREIGN KEY")),
            Err(e) => Err(e),
        },
        ast::AlterTableOperation::ValidateConstraint { name } => Ok(Change::Validate { name: crate::text::ident(name), met: None }),
        ast::AlterTableOperation::RenameConstraint { old_name, new_name } => Ok(Change::Rename { name: crate::text::ident(old_name), to: crate::text::ident(new_name) }),
        ast::AlterTableOperation::DropConstraint { if_exists, name, drop_behavior } => Ok(Change::Drop { name: crate::text::ident(name), if_exists: *if_exists, cascade: *drop_behavior == Some(ast::DropBehavior::Cascade) }),
        _ => return None,
    })
}

/// `ALTER TABLE [ONLY] t ALTER CONSTRAINT k {[NOT] DEFERRABLE | INITIALLY {DEFERRED | IMMEDIATE} | [NOT] ENFORCED}…`, which sqlparser
/// doesn't read, as the change to a FOREIGN KEY (`apply`). Read in `write::parse` before the other readers of the text that look at
/// ALTER. None: another statement.
pub(crate) fn altered(sql: &str) -> Option<Stmt> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser};
    if !crate::text::contains_ci(sql, "alter constraint") {
        return None;
    }
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql).ok()?;
    p.expect_keywords(&[Keyword::ALTER, Keyword::TABLE]).ok()?;
    if p.peek_keyword(Keyword::IF) {
        let why = crate::codes::coded("0A000", "ALTER TABLE IF EXISTS … ALTER CONSTRAINT isn't taken yet: leave IF EXISTS out");
        return Some(Stmt::of_error(&why, format!("{why:#}")));
    }
    let _ = p.parse_keyword(Keyword::ONLY); // (ONLY t is t: no table inherits another)
    let table = p.parse_object_name(false).ok()?;
    if !p.parse_keywords(&[Keyword::ALTER, Keyword::CONSTRAINT]) {
        return None;
    }
    let name = p.parse_identifier().ok()?;
    Some(match alter_options(&mut p, &name) {
        Ok(change) => Stmt::Ddl(vec![crate::ddl::Ddl::Constraint { table: crate::text::object(&table), change }]),
        Err(e) => Stmt::of_error(&e, format!("{e:#}")),
    })
}

/// The options after `ALTER CONSTRAINT name`: each of DEFERRABLE (or NOT), INITIALLY DEFERRED | IMMEDIATE and ENFORCED (or NOT
/// ENFORCED) at most once, and at least one. Its DEFERRABLE is read as `defer_of` reads CREATE's (INITIALLY DEFERRED makes it
/// DEFERRABLE, so NOT DEFERRABLE with it is refused).
fn alter_options(p: &mut datafusion::sql::sqlparser::parser::Parser, name: &datafusion::sql::sqlparser::ast::Ident) -> Result<Change> {
    use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
    let (mut deferrable, mut initially, mut enforced) = (None::<bool>, None::<bool>, None::<bool>);
    // (a word said twice, or a second one of its pair, is refused: Postgres reads the second as a conflict)
    let set_once = |slot: &mut Option<bool>, v: bool| -> Result<()> {
        ensure!(slot.is_none(), crate::codes::coded("42601", "conflicting or redundant constraint options"));
        *slot = Some(v);
        Ok(())
    };
    while !matches!(p.peek_token().token, Token::SemiColon | Token::EOF) {
        let not = p.parse_keyword(Keyword::NOT);
        if p.parse_keyword(Keyword::DEFERRABLE) {
            set_once(&mut deferrable, !not)?;
        } else if p.parse_keyword(Keyword::ENFORCED) {
            set_once(&mut enforced, !not)?;
        } else if !not && p.parse_keywords(&[Keyword::INITIALLY, Keyword::DEFERRED]) {
            set_once(&mut initially, true)?;
        } else if !not && p.parse_keywords(&[Keyword::INITIALLY, Keyword::IMMEDIATE]) {
            set_once(&mut initially, false)?;
        } else {
            return Err(crate::codes::coded("42601", format!("ALTER CONSTRAINT {}: say DEFERRABLE, INITIALLY DEFERRED or IMMEDIATE, or ENFORCED, after the name", name.value)));
        }
    }
    if deferrable.is_none() && initially.is_none() && enforced.is_none() {
        return Err(crate::codes::coded("42601", format!("ALTER CONSTRAINT {}: say DEFERRABLE, INITIALLY DEFERRED or IMMEDIATE, or ENFORCED, after the name", name.value)));
    }
    let defer = match (deferrable, initially) {
        (None, None) => None,
        (Some(false), Some(true)) => return Err(crate::codes::coded("42601", "constraint declared INITIALLY DEFERRED must be DEFERRABLE")),
        (_, Some(true)) => Some(crate::table_record::Defer::Deferred),
        (Some(true), _) => Some(crate::table_record::Defer::Immediate),
        _ => Some(crate::table_record::Defer::Never),
    };
    Ok(Change::Alter { name: crate::text::ident(name), defer, enforced })
}

/// The lake format a table's checked FOREIGN KEY needs (`format::LINKS`), or an enforced one's (`format::ENFORCED`): asked by the
/// node that reads its words (`write::create_spec`) and the leader that keeps it (`write::table_def_as`, `apply`), as
/// `rules::whole::format` is.
pub(crate) async fn links_format(lake: &Lake, enforced: bool) -> Result<()> {
    match enforced {
        true => crate::format::require_ahead(lake, crate::format::ENFORCED, "a FOREIGN KEY Pondra enforces").await,
        false => crate::format::require_ahead(lake, crate::format::LINKS, "a table's FOREIGN KEY, checked on each write").await,
    }
}

/// The type of its own that column `n` (SQL's name) of `m` is held as, beside its Arrow type: a column type's name (uuid, jsonb), or an
/// enum's. None: a plain type's, a VARCHAR(n)'s too.
fn own_type<'a>(m: &'a TableMeta, n: &str) -> Option<&'a str> {
    let col = m.list().columns.iter().find(|c| !c.dropped && c.name == n)?;
    match &col.labels {
        Some(e) => Some(e.of.as_deref().unwrap_or("enum")),
        None => col.held.as_deref().and_then(crate::column_types::named).map(|t| t.name),
    }
}

/// A table's FOREIGN KEY checked on writes (`on` set: `rules::create::constraints_of`) made a link on the leader, before it
/// is kept: its parent found by its lake name (`ddl::resolve`, invariant 49), the parent's PRIMARY KEY taken where no
/// columns are named, and checked as Postgres checks it (L6's rules 4 and 5); an id given where it has none (as
/// `Expect::id`). `table` is the child's lake name and `own` its entry (a self-reference's parent). A fact (`on` None)
/// is left as it is. In a transaction's own statement (`txn::link_kept`) the parent is the table as the transaction has it
/// (`txn::own_in`): one it made, altered or renamed is found, and one it dropped is not.
pub(crate) async fn link_to(lake: &Lake, table: &str, own: &TableMeta, c: &mut Constraint) -> Result<()> {
    use crate::codes::coded;
    let enforced = c.is_held_link();
    if enforced {
        c.on = Some(OnViolation::Fail); // (as `foreign` reads it: a spec posted as JSON says what it likes; NOT VALID is `change`'s, kept as it is)
    }
    if c.kind != Kind::ForeignKey || c.on.is_none() {
        return Ok(());
    }
    let Some((written, keys)) = c.references.clone() else {
        if enforced {
            return Err(coded("42601", format!("constraint \"{}\": a FOREIGN KEY names the table it REFERENCES", c.name)));
        }
        return Ok(());
    };
    let (elsewhere, parent) = crate::ddl::resolve(lake, &written).await?;
    if elsewhere.is_some() {
        return Err(coded("0A000", format!("cross-database references are not implemented: \"{written}\"; name a table of this database in REFERENCES")));
    }
    let short = parent.rsplit('.').next().unwrap_or(&parent).to_string();
    let found: Option<Arc<TableMeta>>;
    let p: &TableMeta = match parent == table {
        true => own,
        false => {
            found = match crate::txn::own_in(lake, &parent) {
                Some(here) => here,
                None if crate::facts::is_view(lake, &parent).await? => return Err(coded("42809", format!("referenced relation \"{short}\" is not a table"))),
                None => lake.cat.get::<TableMeta>(&crate::store::table_key(&parent)).await?.filter(|_| !crate::sys::hidden(&parent)).map(Arc::new),
            };
            found.as_deref().ok_or_else(|| coded("42P01", format!("relation \"{written}\" does not exist")))?
        }
    };
    let (p, child) = (p.logical_ref(), own.logical_ref()); // (SQL's names)
    if enforced {
        crate::links::may_be_named(lake, table, &parent, &p).await?;
    }
    if keys.iter().enumerate().any(|(i, k)| keys[..i].contains(k)) {
        return Err(coded("42830", "foreign key referenced-columns list must not contain duplicates")); // (`(x, x)` was taken for UNIQUE (x, y))
    }
    let keys = match keys.is_empty() {
        true => match primary_key(&p, enforced) {
            [] => return Err(coded("42704", format!("there is no primary key for referenced table \"{short}\""))),
            pk => pk.to_vec(),
        },
        false => {
            if let Some(k) = keys.iter().find(|k| !p.columns().any(|(n, _)| n == k.as_str())) {
                return Err(coded("42703", format!("column \"{k}\" referenced in foreign key constraint does not exist")));
            }
            if !keyed_by(&p, &keys, enforced) {
                return Err(coded("42830", format!("there is no unique constraint matching given keys for referenced table \"{short}\"")));
            }
            keys
        }
    };
    if keys.len() != c.columns.len() {
        return Err(coded("42830", "number of referencing and referenced columns for foreign key disagree"));
    }
    let type_of = |m: &TableMeta, n: &str| m.columns().find(|(col, _)| *col == n).map(|(_, t)| t.to_string()).unwrap_or_default();
    for (a, b) in c.columns.iter().zip(&keys) {
        let (ta, tb) = (type_of(&*child, a.as_str()), type_of(&*p, b.as_str()));
        let (da, db) = (crate::answer::dtype(&ta)?, crate::answer::dtype(&tb)?);
        // (an enforced key's columns are of one type of their own too: a uuid's or an enum's text is never TEXT's, as in Postgres)
        let (ka, kb) = (own_type(&child, a), own_type(&p, b));
        if !(da == db || crate::casts::widens(&da, &db) || crate::casts::widens(&db, &da)) || (enforced && ka != kb) {
            let shown = |own: Option<&str>, t: &str| own.map_or_else(|| crate::type_names::named(t).to_string(), str::to_string);
            return Err(coded("42804", format!("foreign key constraint \"{}\" cannot be implemented: Key columns \"{a}\" of the referencing table and \"{b}\" of the referenced table are of incompatible types: {} and {}.", c.name, shown(ka, &ta), shown(kb, &tb))));
        }
        if enforced && ka == Some("jsonb") {
            return Err(coded("0A000", format!("{a} is JSONB, whose equal values have many spellings, so a FOREIGN KEY on it isn't enforced yet: write NOT ENFORCED")));
        }
    }
    if enforced {
        // (a column with a merge function holds what its rows' values make together, which no look of one write's rows can see)
        let merged = |m: &TableMeta, of: &[String]| of.iter().find(|n| m.merge.contains_key(n.as_str())).cloned();
        if let Some(n) = merged(&child, &c.columns).or_else(|| merged(&p, &keys)) {
            return Err(coded("0A000", format!("{n} has a merge function, so a FOREIGN KEY on it isn't enforced yet: write NOT ENFORCED")));
        }
        // (a merge table's rows add up as they're read: an action that changes the rows that name a parent would change rows no write
        // wrote, and each delete of the parent would be refused by it)
        let acting = [("ON DELETE", c.held.on_delete), ("ON UPDATE", c.held.on_update)].into_iter().find(|(_, a)| a.acts());
        if let (Some((on, a)), false) = (acting, own.merge.is_empty()) {
            return Err(coded("0A000", format!("{table} is a merge table, whose rows add up as they're read: {on} {} can't change them; leave it out", a.word())));
        }
    }
    c.references = Some((parent, keys));
    if c.id.is_empty() {
        c.id = uuid::Uuid::new_v4().to_string(); // (dropped and added again, it counts from 0)
    }
    Ok(())
}

/// Table `p`'s PRIMARY KEY, its key's columns or a fact's (`p` by SQL's names); none is empty. `enforced`: a fact's is none, as
/// nothing keeps its values once each.
fn primary_key(p: &TableMeta, enforced: bool) -> &[String] {
    match p.key.is_empty() && !enforced {
        false => p.key.as_slice(),
        true => p.constraints.iter().find(|k| k.kind == Kind::PrimaryKey).map_or(&[][..], |k| k.columns.as_slice()),
    }
}

/// Are `keys` what a FOREIGN KEY may name of table `p` (by SQL's names): its PRIMARY KEY's columns or a UNIQUE's, in any order?
/// For an `enforced` key, one Pondra keeps.
pub(crate) fn keyed_by(p: &TableMeta, keys: &[String], enforced: bool) -> bool {
    let same = |set: &[String]| set.len() == keys.len() && keys.iter().all(|k| set.contains(k));
    same(primary_key(p, enforced)) || p.constraints.iter().any(|k| (k.is_plain_unique() || (!enforced && matches!(k.kind, Kind::Unique | Kind::PrimaryKey))) && same(&k.columns))
}

/// Is link `c`'s parent in the catalog still, with the key it names? What a transaction's COMMIT asks of one that another
/// session may have dropped, renamed or changed since `link_to` found it (`txn::write_links`).
pub(crate) async fn still_there(lake: &Lake, c: &Constraint) -> Result<bool> {
    let Some((parent, keys)) = &c.references else { return Ok(true) };
    Ok(lake.cat.get::<TableMeta>(&crate::store::table_key(parent)).await?.is_some_and(|p| keyed_by(&p.logical_ref(), keys, c.enforced)))
}

/// The refusal of a FOREIGN KEY said ON VIOLATION FAIL, `name` on `table` to `parent`, whose `n` rows already there break it
/// (`apply`, and a transaction's, `txn::link_kept`); `enforced`: the key is one Pondra keeps.
pub(crate) fn broken_already(table: &str, name: &str, parent: &str, n: u64, enforced: bool) -> anyhow::Error {
    let (rows, have) = if n == 1 { ("row", "has") } else { ("rows", "have") };
    let hint = match enforced {
        true => "delete or fix them first, or add it NOT ENFORCED, which counts them",
        false => "delete or fix them first, or add it without ON VIOLATION FAIL, which counts them",
    };
    let e = crate::codes::Violation(format!("insert or update on table \"{}\" violates foreign key constraint \"{name}\": {n} {rows} already there {have} a key no row of \"{parent}\" holds ({hint})", crate::text::split(table).1), "23503");
    About::constraint(table, name).on(e.into())
}

/// A FOREIGN KEY kept as a link (`on` set) reads every row of its parent (`rules::links`): its writes' refusals and counts,
/// and ALTER … ADD's count of the rows already breaking it, tell which keys the parent holds. So its maker reads all of
/// the parent, as Postgres asks REFERENCES on it (12-08 audit M1): refused 42501 otherwise, where the statement comes in
/// (`may_reference_in`). One referencing its own table, or another database's (`link_to` refuses it), or a fact (`on`
/// None, never read) asks nothing more.
pub(crate) async fn may_reference(lake: &Lake, table: &str, c: &Constraint, scope: &crate::rights::Scope) -> Result<()> {
    let Some((written, _)) = c.references.as_ref().filter(|_| c.kind == Kind::ForeignKey && c.on.is_some()) else { return Ok(()) };
    if scope.whole() {
        return Ok(());
    }
    let ((elsewhere, parent), (_, own)) = (crate::ddl::resolve(lake, written).await?, crate::ddl::resolve(lake, table).await?);
    if elsewhere.is_some() || parent == own {
        return Ok(());
    }
    let short = parent.rsplit('.').next().unwrap_or(&parent);
    if !scope.reads_all(&parent) {
        return Err(crate::codes::coded("42501", format!("permission denied for table {short}: a FOREIGN KEY reads every key it holds, so its maker reads all of it (SELECT on {short}, its rows and columns unfiltered)")));
    }
    use crate::rights::Privilege;
    let deletes = scope.holds(&Privilege::Delete, &parent, false) == Some(None) && scope.rows(&Privilege::Delete, &parent).is_none();
    if c.enforced && !deletes {
        return Err(crate::codes::coded("42501", format!("permission denied for table {short}: a FOREIGN KEY Pondra enforces can refuse its deletes, so its maker may delete all of it (DELETE on {short}, its rows unfiltered)")));
    }
    Ok(())
}

/// Each FOREIGN KEY a statement makes (`links_made`), asked of its maker (`may_reference`).
pub(crate) async fn may_reference_in(lake: &Lake, stmt: &crate::write::Stmt, scope: &crate::rights::Scope) -> Result<()> {
    for (table, k) in links_made(lake, stmt).await? {
        may_reference(lake, &table, &k, scope).await?;
    }
    Ok(())
}

/// The constraints a statement gives a table, each with that table, among them every FOREIGN KEY it makes: CREATE TABLE's and ALTER
/// TABLE … ADD CONSTRAINT's; the one an ALTER CONSTRAINT makes ENFORCED, as it will be; CREATE OR ALTER TABLE's, kept or new; CREATE
/// TABLE … CLONE's, all its source has (the clone takes them whole: 12-09 audit M10), with IF NOT EXISTS too. A statement whose
/// table isn't here, or whose constraints don't read, is left to its own refusal, later. Read by who may make one (`may_reference_in`) and by
/// a project's fence (`protect::outside`).
pub(crate) async fn links_made(lake: &Lake, stmt: &crate::write::Stmt) -> Result<Vec<(String, Constraint)>> {
    let mut out = vec![];
    match stmt {
        crate::write::Stmt::Create(c) => {
            let table = crate::text::object(&c.name);
            let Ok(what) = crate::rules::create::carried(c) else { return Ok(out) };
            let Ok(all) = crate::rules::create::constraints_of(c, &table, &what.links) else { return Ok(out) };
            out.extend(all.into_iter().map(|k| (table.clone(), k)));
        }
        crate::write::Stmt::Ddl(ds) => {
            for mut d in ds {
                // (what IF NOT EXISTS and OR REPLACE wrap is asked as it is: `CREATE TABLE IF NOT EXISTS c CLONE t`, 12-10 audit M3)
                while let crate::ddl::Ddl::Unless { then, .. } | crate::ddl::Ddl::Replacing { then, .. } = d {
                    d = &**then;
                }
                match d {
                    crate::ddl::Ddl::Constraint { table, change: Change::Add(k, _) } => out.push((table.clone(), k.clone())),
                    // (it reads its parent, and can refuse its deletes, as an ADD does: the link it names is the entry's)
                    crate::ddl::Ddl::Constraint { table, change: Change::Alter { name, enforced: Some(true), .. } } => {
                        let named = kept_on(lake, table).await?.into_iter().filter(|k| k.name == *name);
                        out.extend(named.map(|k| (table.clone(), Constraint { enforced: true, ..k })));
                    }
                    crate::ddl::Ddl::Clone { name, from } => out.extend(kept_on(lake, from).await?.into_iter().map(|k| (name.clone(), k))),
                    crate::ddl::Ddl::Object(crate::objects::Op::OrAlterTable { sql, .. }) => {
                        if let Some(made @ crate::write::Stmt::Create(_)) = crate::write::parse(sql) {
                            out.extend(Box::pin(links_made(lake, &made)).await?);
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    Ok(out)
}

/// The constraints of the table a statement names `name`: none of a table that isn't there, or is an attached lake's (its statement
/// refuses it). A name that can't be looked up is an error, never none: a fence asks this.
async fn kept_on(lake: &Lake, name: &str) -> Result<Vec<Constraint>> {
    let (None, own) = crate::ddl::resolve(lake, name).await? else { return Ok(vec![]) };
    Ok(lake.cat.get::<TableMeta>(&crate::store::table_key(&own)).await?.map_or(vec![], |m| m.constraints))
}

/// `puts` committed, then the flushes sequenced before them waited for (the sequencer's block): every write that reads
/// the new entry checks it, and a count at `lake.visible()` sees every row flushed before.
async fn kept_then_settled(lake: &Lake, puts: Vec<(String, Vec<u8>)>) -> Result<()> {
    lake.cat.commit(puts, &[]).await?;
    settled(lake).await
}

/// The flushes sequenced before now are in: those that were on their way when a rule was kept, which didn't meet it.
async fn settled(lake: &Lake) -> Result<()> {
    match lake.to.get() {
        Some(to) => to.block().await.map(|_| ()), // (a flush through the sequencer)
        None => Ok(()),
    }
}

/// Refused (23503) if a row of `table` (its entry `m`) breaks its NOT VALID key `c`.
async fn proves(lake: &Lake, table: &str, m: &TableMeta, c: &Constraint) -> Result<()> {
    settled(lake).await?;
    let named = c.named(&|s: &String| m.name_of(s).to_string());
    match violations(lake, table, &named, lake.visible()).await?.unwrap_or_default() {
        0 => Ok(()),
        n => Err(broken_already(table, &c.name, c.references.as_ref().map_or("", |(p, _)| p.as_str()), n, true)),
    }
}

/// VALIDATE CONSTRAINT's long part, on the leader before the lake's lock: a NOT VALID key's rows are looked at while every other
/// statement, COMMIT and move goes on. Each row written since the key was kept has met it, so what holds now holds from here on:
/// `apply` takes it for that key (`met`, its id). Whatever else is wrong with `d` is `apply`'s to say.
pub(crate) async fn proved_first(lake: &Lake, mut d: crate::ddl::Ddl) -> Result<crate::ddl::Ddl> {
    if let crate::ddl::Ddl::Constraint { table, change: Change::Validate { name, met } } = &mut d {
        let Ok((None, at)) = crate::ddl::resolve(lake, table).await else { return Ok(d) };
        let Some(m) = lake.cat.meta(&crate::store::table_key(&at)).await? else { return Ok(d) };
        if let Some(c) = m.constraints.iter().find(|c| c.name == *name && c.is_held_link() && c.held.unproven) {
            proves(lake, &at, &m, c).await?;
            *met = Some(c.id.clone());
        } else if let Some(id) = m.check_unproven(name.as_str()).map(str::to_string) {
            checks_hold(lake, &at, &m, name.as_str()).await?;
            *met = Some(id);
        }
    }
    Ok(d)
}

/// Refused (23514) if a row of `table` (its entry `m`) breaks its NOT VALID CHECK `name`: the look VALIDATE CONSTRAINT makes, before the
/// lake's lock (`proved_first`) and under it (`apply`) alike. A NULL passes, as Postgres's CHECK does (`asked`).
async fn checks_hold(lake: &Lake, table: &str, m: &TableMeta, name: &str) -> Result<()> {
    settled(lake).await?; // (the flushes sequenced before now are in, as `proves` waits for them)
    let cond = m.checks.iter().find(|(n, _)| n == name).map(|(_, c)| c.clone()).ok_or_else(|| anyhow::anyhow!("no check {name} on {table}"))?;
    match broken(lake, table, &crate::write::sql_name(table), &Rule::Check(name.to_string(), cond), lake.visible(), &[]).await? {
        None => Ok(()),
        Some(refused) => Err(refused),
    }
}

/// Under the lake's lock: `table`'s FOREIGN KEY `name`, whose rows were all looked at, says so (`Held::unproven`).
async fn proven(lake: &Lake, table: &str, name: &str) -> Result<()> {
    let key = crate::store::table_key(table);
    let mut m = lake.cat.get::<TableMeta>(&key).await?.ok_or_else(|| anyhow::anyhow!("no table {table}"))?;
    m.constraints.iter_mut().filter(|c| c.name == name).for_each(|c| c.held.unproven = false);
    lake.cat.commit(vec![(key, crate::store::json(&m))], &[]).await?;
    Ok(())
}

/// Leader, under the lake's lock: a rule on `table`'s entry (`after`; `before` it as it was, `off` takes the rule off one) kept
/// first, and with it `also`, so every write from here on is held to it (refused, from a node that doesn't know of it yet:
/// `log::commit`); then, once the flushes sequenced before it are in, what `look` finds among the rows there, given the moment to read
/// them at (taken here: a read point from before the rule was kept would miss a write that landed between the two). Unless that
/// `holds`, the entry is as it was again. So it is too when whoever asked goes away meanwhile (`Unproved`).
async fn kept_while<T>(lake: &Lake, table: &str, (before, after): (&TableMeta, &TableMeta), off: impl Fn(&mut TableMeta) + Send + Sync + 'static, also: Vec<(String, Vec<u8>)>, look: impl AsyncFnOnce(u64) -> Result<T>, holds: impl Fn(&T) -> bool) -> Result<T> {
    let entry = |m: &TableMeta| (crate::store::table_key(table), crate::store::json(m));
    // (a rule the entry had already isn't this ALTER's to take off: a SET NOT NULL of a column that is, stopped)
    let had = crate::store::json(before) == crate::store::json(after);
    let unproved = Unproved { lock: lock_of(lake).filter(|_| !had), table: table.to_string(), of: after.itself(table), off: Box::new(off) };
    let found = async {
        kept_then_settled(lake, also.into_iter().chain([entry(after)]).collect()).await?;
        look(lake.visible()).await
    }
    .await;
    if !found.as_ref().is_ok_and(holds) {
        lake.cat.commit(vec![entry(before)], &[]).await?; // (under the lock: nothing else rewrote the entry)
    }
    unproved.settled();
    found
}

/// A rule kept on a table's entry whose rows are still looked at (`kept_while`). Dropped so, its ALTER was cancelled, ran out
/// of time or lost its client, and let go of the lake's lock too: the rule comes off again, under the lock, as that ALTER was
/// never answered. (A leader that dies meanwhile leaves it on.)
struct Unproved {
    lock: Option<Arc<crate::lake_lock::LakeLock>>,
    table: String,
    of: crate::store::Itself,
    off: Box<dyn Fn(&mut TableMeta) + Send + Sync>,
}

impl Unproved {
    /// Its rows hold it, or it is off.
    fn settled(mut self) { self.lock = None }
}

impl Drop for Unproved {
    fn drop(&mut self) {
        let Some((lock, lake)) = self.lock.take().and_then(|l| l.lake().map(|lake| (l, lake))) else { return };
        if tokio::runtime::Handle::try_current().is_err() {
            return; // (no runtime: the node is gone)
        }
        let (table, of) = (self.table.clone(), self.of.clone());
        let off: Arc<dyn Fn(&mut TableMeta) + Send + Sync> = Arc::from(std::mem::replace(&mut self.off, Box::new(|_| ())));
        // (owed to the lake's lock, whose next holder does it before anything else: an ALTER that waits for the lock already would
        // find the rule there, be answered, and lose it to this undo. The stopped ALTER's guard is held further out than this, so
        // it goes after: the next holder finds the undo owed)
        let owed: crate::lake_lock::Owed = Arc::new(move |lake: Arc<Lake>| -> futures::future::BoxFuture<'static, ()> {
            let (table, of, off) = (table.clone(), of.clone(), off.clone());
            Box::pin(async move {
                let key = crate::store::table_key(&table);
                let undone = async {
                    let Some(mut m) = lake.cat.get::<TableMeta>(&key).await?.filter(|m| m.itself(&table) == of) else { return Ok(()) }; // (dropped, or made anew)
                    let was = m.clone();
                    off(&mut m);
                    lake.cat.commit(vec![(key, crate::store::json(&m))], &[]).await?;
                    crate::links::let_off(&lake, &was).await;
                    Ok::<(), anyhow::Error>(())
                };
                if let Err(e) = undone.await {
                    eprintln!("{table} keeps a rule whose ALTER TABLE was stopped before its rows were looked at: {e:#}. Drop it, or add it again");
                }
            })
        });
        lock.owe(owed);
        // (taken and let go: the rule goes though nobody else comes)
        let node = lake.node.clone();
        node.tasks.spawn_as(crate::auth::caller(), async move { drop(lock.lock().await) });
    }
}

/// Leader, under the lake's lock: carry out a change of `table`'s constraints. A UNIQUE or a CHECK
/// added must hold for every row already there.
pub async fn apply(lake: &Lake, table: &str, change: Change) -> Result<serde_json::Value> {
    let key = crate::store::table_key(table);
    let mut m: TableMeta = lake.cat.get(&key).await?.ok_or_else(|| anyhow::anyhow!("relation \"{table}\" does not exist"))?;
    if let Some(f) = m.kept_by() {
        return Err(TableMeta::kept_elsewhere(table, f, "its constraints are Iceberg's: a constraint would change only Pondra's record"));
    }
    ensure!(!crate::sys::hidden(table) && lake.cat.get::<crate::views::View>(&crate::views::view_key(table)).await?.is_none(), "{table} is a view's: a constraint is on a table");
    let change = match change {
        Change::AddRule(mut e) => {
            e.name = rule_name(table, &m, &e); // (M1)
            ensure!(!taken(table, &m, &e.name), name_taken(table, &e.name, false));
            match e.on {
                crate::rules::OnViolation::Fail => Change::AddCheck(e.name, e.check),
                _ => return added_rule(lake, table, m, e).await,
            }
        }
        other @ Change::AddUnproven(..) => named_check(table, &m, other),
        other => other,
    };
    // (a NOT ENFORCED FOREIGN KEY made enforced is the Add that takes its place, as a new key is made: the entry before it is
    // `restore`, which a refusal or a cancelled ALTER puts back, the link with it)
    let mut restore = None;
    let change = match change {
        Change::Alter { name, defer, enforced: Some(true) } => {
            let old = m.constraints.iter().find(|c| c.name == name && c.kind == Kind::ForeignKey && !c.enforced).cloned();
            match old {
                Some(old) => {
                    let sql_names = old.named(&|s: &String| m.name_of(s).to_string());
                    let held = crate::table_record::Held { defer: defer.unwrap_or(old.held.defer), ..old.held };
                    restore = Some(m.clone());
                    m.constraints.retain(|c| c.name != name);
                    Change::Add(Constraint { enforced: true, on: Some(OnViolation::Fail), id: String::new(), held, ..sql_names }, false)
                }
                None => Change::Alter { name, defer, enforced: Some(true) },
            }
        }
        other => other,
    };
    let mut gone = vec![]; // (hidden tables the change lets go)
    let mut was = None; // (the entry before a DROP: its enforced keys let their parents off)
    let mut puts = vec![]; // (with the entry: a link's findings tables)
    let out = match change {
        Change::Add(mut c, if_not_exists) => {
            let there = c.is_checked_unique() && unique_named(lake, table, &m, &mut c, if_not_exists, &Default::default()).await?;
            if there || (if_not_exists && taken(table, &m, &c.name)) {
                return Ok(there_already(table, &c.name));
            }
            ensure!(!taken(table, &m, &c.name), name_taken(table, &c.name, false));
            ensure!(c.kind != Kind::PrimaryKey || (m.key.is_empty() && !m.constraints.iter().any(|k| k.kind == Kind::PrimaryKey)), "multiple primary keys for table \"{table}\" are not allowed");
            stored_of(table, &m, &c.columns)?; // (a missing column is refused before a FOREIGN KEY's parent is looked up)
            link_to(lake, table, &m, &mut c).await?; // (a FOREIGN KEY: its parent found, an id given)
            let (name, before) = (c.name.clone(), restore.take().unwrap_or_else(|| m.clone()));
            // (the link an ALTER made enforced, as it was: what a refusal or a cancelled ALTER puts back, `unnamed_or`)
            let back = before.constraints.iter().find(|k| k.name == name).cloned();
            ruled(table, &mut m, &Rule::Key(c.clone()))?;
            crate::over::format(lake, std::slice::from_ref(&c)).await?;
            if let (true, Some(k)) = (c.is_held_link(), m.constraints.last_mut()) {
                k.held.unproven = true; // (until its rows are looked at, below: a leader that dies meanwhile leaves a NOT VALID key, never one that says what it isn't)
            }
            if c.on.is_some() {
                links_format(lake, c.enforced).await?; // (an older node would write past it)
                let found: Vec<crate::rules::Expect> = m.to_rules()?.links.into_iter().filter(|l| l.rule.name == name).map(|l| l.rule).collect();
                puts.extend(crate::views::checked_tables(lake, &found, m.retention_secs, None).await?);
            }
            if c.on == Some(OnViolation::Fail) {
                // (the tables an enforced key names say so in the commit that keeps it, their appends held until it is in: `links::marked`)
                let held = match c.enforced {
                    true => {
                        let (more, held) = crate::links::marked(lake, table, &mut m, Some(c.id.as_str())).await?;
                        puts.extend(more);
                        held
                    }
                    false => None,
                };
                // (a NOT VALID key is kept first, unproven: from that commit every write on either side meets it, and VALIDATE
                // proves its rows; no look is made now)
                if c.held.unproven {
                    puts.push((key, crate::store::json(&m)));
                    lake.cat.commit(puts, &[]).await?;
                    drop(held);
                    return Ok(serde_json::json!({"table": table, "constraint": name}));
                }
                // (the rows already there are counted as the node reads them. A node that checked a write's rows against the old
                // entry has its flush refused by the leader (`log`'s step 2, `Ack::stale`), its checked append (`append`), or its
                // transaction's COMMIT (`txn::Commit::met`), and the rows are sent again, checked.) The hold goes first: the entries
                // are in when this runs, `kept_while`, and the count may take long.
                let look = async |at| {
                    drop(held);
                    Ok(violations(lake, table, &c, at).await?.unwrap_or_default())
                };
                let found = kept_while(lake, table, (&before, &m), unnamed_or(&name, back), puts, look, |n| *n == 0).await;
                if !matches!(found, Ok(0)) {
                    crate::links::let_off(lake, &m).await; // (the key is off again)
                }
                let n = found?;
                if n == 0 {
                    if c.enforced {
                        proven(lake, table, &name).await?;
                    }
                    return Ok(serde_json::json!({"table": table, "constraint": name}));
                }
                let parent = c.references.as_ref().map(|(p, _)| p.as_str()).unwrap_or_default();
                return Err(broken_already(table, &name, parent, n, c.enforced));
            }
            if c.enforced {
                // (it goes if two rows already there share a value: every row, granted or not, `broken`)
                let from = crate::write::sql_name(table);
                let key = Rule::Key(c.clone());
                let look = async |at| broken(lake, table, &from, &key, at, &[]).await;
                return match kept_while(lake, table, (&before, &m), unnamed_or(&name, back), vec![], look, Option::is_none).await? {
                    None => Ok(serde_json::json!({"table": table, "constraint": name})),
                    Some(refused) => Err(refused),
                };
            }
            match c.on {
                Some(_) => serde_json::json!({"table": table, "constraint": name, "link": c}), // (Keep or DROP ROW: `write::breaking` counts its rows)
                None => serde_json::json!({"table": table, "constraint": name}),
            }
        }
        Change::AddRule(_) => unreachable!("an AddRule is an AddCheck or added above"),
        Change::AddCheck(name, cond) => {
            return added_check(lake, table, m, name, cond).await;
        }
        Change::AddUnproven(name, cond) => {
            return added_unproven(lake, table, m, name, cond).await;
        }
        Change::Rename { name, to } => {
            let short = table.rsplit('.').next().unwrap_or(table);
            if !taken(table, &m, &name) {
                return Err(crate::codes::coded("42704", format!("constraint \"{name}\" for table \"{short}\" does not exist")));
            }
            let index = index_named(table, &m, &name);
            ensure!(!taken(table, &m, &to), name_taken(table, &to, index && index_named(table, &m, &to)));
            ensure!(!index || !crate::index::Names::default().taken(lake, &crate::text::join(crate::text::split(table).0, &to)).await?, name_taken(table, &to, true));
            // (one takes the new name, the key first: a table from before CREATE TABLE refused a name given twice may have two of
            // one name, and this is how they are told apart)
            if is_key(table, &m, &name) {
                m.key_name = to.clone();
            } else {
                m.unproven.iter_mut().filter(|(n, _)| *n == name).for_each(|(n, _)| *n = to.clone()); // (an unproven CHECK keeps its id)
                if let Some(n) = m.constraints.iter_mut().map(|c| &mut c.name).chain(m.checks.iter_mut().map(|(n, _)| n)).chain(m.expect.iter_mut().map(|e| &mut e.name)).find(|n| **n == name) {
                    *n = to.clone();
                }
            }
            serde_json::json!({"table": table, "constraint": name, "renamed": to})
        }
        Change::Validate { name, met } => {
            let short = table.rsplit('.').next().unwrap_or(table);
            if !taken(table, &m, &name) {
                return Err(no_constraint(table, &name));
            }
            let not_fk = || crate::codes::coded("42809", format!("constraint \"{name}\" of relation \"{short}\" is not a foreign key, check, or not-null constraint"));
            let found = m.constraints.iter().find(|c| c.name == name).cloned();
            match found {
                // (a NOT VALID key's rows are proved now: every row written since met it, from the commit that kept it, so none is looked at again)
                Some(c) if c.is_held_link() && c.held.unproven => {
                    if met != Some(c.id.clone()) {
                        proves(lake, table, &m, &c).await?;
                    }
                    proven(lake, table, &name).await?;
                    return Ok(serde_json::json!({"table": table, "constraint": name}));
                }
                Some(c) if c.is_held_link() => serde_json::json!({"table": table, "constraint": name}),
                Some(c) if c.kind == Kind::ForeignKey => return Err(crate::codes::coded("42809", "cannot validate NOT ENFORCED constraint")),
                Some(_) => return Err(not_fk()),
                None if is_key(table, &m, &name) => return Err(not_fk()),
                // (a NOT VALID CHECK's rows are looked at here, unless `proved_first` met this id before the lock: then each row since has met it)
                None if m.check_unproven(&name).is_some() => {
                    if met.as_deref() != m.check_unproven(&name) {
                        checks_hold(lake, table, &m, &name).await?;
                    }
                    m.unproven.retain(|(n, _)| *n != name);
                    lake.cat.commit(vec![(key, crate::store::json(&m))], &[]).await?;
                    return Ok(serde_json::json!({"table": table, "constraint": name}));
                }
                // (a CHECK or a rule: each row was checked as it came, so there is nothing to prove)
                None => serde_json::json!({"table": table, "constraint": name}),
            }
        }
        Change::Alter { name, defer, enforced } => {
            let short = table.rsplit('.').next().unwrap_or(table);
            if !taken(table, &m, &name) {
                return Err(no_constraint(table, &name));
            }
            if enforced == Some(false) {
                was = Some(m.clone()); // (a key let go of: its parent is let off, as `let_off` does for a DROP)
            }
            let Some(k) = m.constraints.iter_mut().find(|c| c.name == name && c.kind == Kind::ForeignKey) else {
                return Err(crate::codes::coded("42809", format!("constraint \"{name}\" of relation \"{short}\" is not a foreign key constraint")));
            };
            // (NOT ENFORCED: a link that keeps its rows and is checked on each write, as `ALTER … ADD … NOT ENFORCED` makes one)
            let unenforce = enforced == Some(false) && k.enforced;
            if unenforce {
                (k.enforced, k.on, k.held) = (false, Some(OnViolation::Keep), Default::default());
            }
            if let Some(d) = defer {
                ensure!(k.enforced || d == crate::table_record::Defer::Never, crate::codes::coded("0A000", "DEFERRABLE: only a FOREIGN KEY Pondra enforces may wait: write ENFORCED with it"));
                // (a transaction that kept an orphan while the key could wait would COMMIT after this, where no key that never waits is looked up: its rows met another id, 40001)
                if k.held.defer != crate::table_record::Defer::Never && d == crate::table_record::Defer::Never {
                    k.id = uuid::Uuid::new_v4().to_string();
                }
                k.held.defer = d;
            }
            if unenforce {
                links_format(lake, false).await?; // (an older node would write past a link)
                let found: Vec<crate::rules::Expect> = m.to_rules()?.links.into_iter().filter(|l| l.rule.name == name).map(|l| l.rule).collect();
                puts.extend(crate::views::checked_tables(lake, &found, m.retention_secs, None).await?);
            }
            serde_json::json!({"table": table, "constraint": name})
        }
        Change::Drop { name, if_exists, .. } => {
            if is_key(table, &m, &name) {
                return Err(crate::codes::coded("0A000", format!("constraint \"{name}\" of relation \"{table}\" is its PRIMARY KEY, which is how a table keeps its rows, so it isn't dropped in place: a table without one is made of its rows (CREATE TABLE … AS SELECT * FROM {})", crate::write::sql_name(table))));
            }
            was = Some(m.clone());
            if m.constraints.iter().any(|c| c.name == name && c.is_checked_unique()) {
                let uses = crate::links::rest_on(lake, table, &m, &name).await?;
                if !uses.is_empty() {
                    return Err(crate::ddl::constraint_used(&name, table, &uses)); // (2BP01; DROP INDEX comes here too)
                }
            }
            let Some(lost) = unruled(&mut m, &name) else { return none_dropped(table, &name, if_exists) };
            gone = lost; // (a whole-table rule's running totals go with it)
            serde_json::json!({"table": table, "constraint": name, "dropped": true})
        }
    };
    puts.push((key, crate::store::json(&m)));
    lake.cat.commit(puts, &gone).await?;
    if let Some(was) = &was {
        crate::links::let_off(lake, was).await;
    }
    Ok(out)
}

/// A CHECK (`name`, its condition `cond`) added to `table` (its entry `m`): every row there holds it, and each written from
/// here on.
async fn added_check(lake: &Lake, table: &str, mut m: TableMeta, name: String, cond: String) -> Result<serde_json::Value> {
    let (before, rule) = (m.clone(), Rule::Check(name.clone(), cond));
    ruled(table, &mut m, &rule)?;
    match held_rule(lake, table, (&before, &m), unnamed(&name), &rule).await? {
        None => Ok(serde_json::json!({"table": table, "constraint": name})),
        Some(refused) => Err(refused),
    }
}

/// A CHECK said NOT VALID (`name`, `cond`) added to `table` (its entry `m`): kept in one commit, so each write from it on meets it, and
/// no row is looked at now (a row that breaks it doesn't refuse it: VALIDATE CONSTRAINT looks, `checks_hold`). Its condition is planned
/// first, so one that doesn't plan is refused with nothing kept. Not `kept_while`: no look is made that a write could beat.
async fn added_unproven(lake: &Lake, table: &str, mut m: TableMeta, name: String, cond: String) -> Result<serde_json::Value> {
    unproven_added(table, &mut m, &name, &cond, uuid::Uuid::new_v4().to_string())?;
    planned_check(lake, table, &Rule::Check(name.clone(), cond)).await?;
    lake.cat.commit(vec![(crate::store::table_key(table), crate::store::json(&m))], &[]).await?;
    Ok(serde_json::json!({"table": table, "constraint": name}))
}

/// A NOT VALID CHECK (`name`, `cond`, given the id `id`) put on `m` in memory: `ruled` (a name taken, or a condition that names no column,
/// is refused) and its mark (`TableMeta::unproven`). The one place a mark is made: the leader's `added_unproven` and a transaction's ALTER
/// (`txn`'s `made_body`).
pub(crate) fn unproven_added(table: &str, m: &mut TableMeta, name: &str, cond: &str, id: String) -> Result<()> {
    ruled(table, m, &Rule::Check(name.to_string(), cond.to_string()))?;
    m.unproven.push((name.to_string(), id));
    Ok(())
}

/// Takes the constraint or check `name` off a table's entry (`unruled`).
fn unnamed(name: &str) -> impl Fn(&mut TableMeta) + Send + Sync + 'static {
    let name = name.to_string();
    move |m| {
        unruled(m, &name);
    }
}

/// `unnamed`, and a link an ALTER made enforced (`back`, as it was) goes back in its place: what an `off` does when that ALTER
/// is refused or cancelled, so the entry is as the ALTER found it (`Unproved`).
fn unnamed_or(name: &str, back: Option<Constraint>) -> impl Fn(&mut TableMeta) + Send + Sync + 'static {
    let off = unnamed(name);
    move |m| {
        off(m);
        if let Some(b) = &back {
            m.constraints.push(b.clone());
        }
    }
}

/// Leader, under the lake's lock: what every row of `table` must be from here on (a CHECK, a NOT NULL), added to its entry
/// (before, then after; `off` takes it off). How many of the rows already there break it (`breaks`, a SELECT of their count):
/// with any, the entry is put back. It is kept first and the rows counted after (`kept_while`), so none slips in between: a
/// node that checked a write's rows against the old entry has them refused by the leader (`log::Part::held`, invariant 553), and
/// those sequenced before it are in when the count is made.
pub(crate) async fn held_from_now(lake: &Lake, table: &str, entries: (&TableMeta, &TableMeta), off: impl Fn(&mut TableMeta) + Send + Sync + 'static, breaks: &str) -> Result<u64> {
    planned_kept(lake, table, entries, off, breaks, async |at| counted(lake, breaks, at).await, |n| *n == 0).await
}

/// `held_from_now` for a rule of the table (`Rule`): the refusal it finds, None when the rows hold it.
pub(crate) async fn held_rule(lake: &Lake, table: &str, entries: (&TableMeta, &TableMeta), off: impl Fn(&mut TableMeta) + Send + Sync + 'static, rule: &Rule) -> Result<Option<anyhow::Error>> {
    let from = crate::write::sql_name(table);
    planned_kept(lake, table, entries, off, &asked(&from, rule), async |at| broken(lake, table, &from, rule, at, &[]).await, Option::is_none).await
}

/// `sql` planned in the lake first (a condition that doesn't plan is refused with nothing kept), then `kept_while` with `look`.
async fn planned_kept<T>(lake: &Lake, table: &str, entries: (&TableMeta, &TableMeta), off: impl Fn(&mut TableMeta) + Send + Sync + 'static, sql: &str, look: impl AsyncFnOnce(u64) -> Result<T>, holds: impl Fn(&T) -> bool) -> Result<T> {
    planned(lake, sql).await?;
    kept_while(lake, table, entries, off, vec![], look, holds).await
}

/// `sql` planned against the lake's every row, down to the plan that would run (which reads a text beside a number, `a > 'x'`): a
/// condition that doesn't plan is refused, and nothing is kept.
async fn planned(lake: &Lake, sql: &str) -> Result<()> {
    crate::engine::sql(&every_row(lake, sql, lake.visible()).await?, sql).await?.create_physical_plan().await?;
    Ok(())
}

/// A NOT VALID CHECK's condition planned in the lake (`planned`), and no row looked at: what a transaction's ALTER … NOT VALID does
/// before it keeps the CHECK (`txn::rule_added`).
pub(crate) async fn planned_check(lake: &Lake, table: &str, rule: &Rule) -> Result<()> {
    planned(lake, &asked(&crate::write::sql_name(table), rule)).await
}

/// `change`, a CHECK an ALTER gave no name (an `AddRule` that fails a write, or a NOT VALID `AddUnproven`), with the name `rule_name` gives
/// it on `table`'s entry `m`; any other change as it is. `named_here` (on the node that runs the ALTER), `apply` (the leader) and a
/// transaction's ALTER (`txn::rule_added`) all call it.
pub(crate) fn named_check(table: &str, m: &TableMeta, change: Change) -> Change {
    match change {
        Change::AddRule(e) if e.on == crate::rules::OnViolation::Fail && e.name.is_empty() => Change::AddCheck(rule_name(table, m, &e), e.check),
        Change::AddUnproven(name, check) if name.is_empty() => {
            let e = crate::rules::Expect { name, check: check.clone(), on: crate::rules::OnViolation::Fail, id: String::new() };
            Change::AddUnproven(rule_name(table, m, &e), check)
        }
        other => other,
    }
}

/// A rule every row of a table must keep, in SQL's names: a column that is NOT NULL, a CHECK (its name and condition), or a UNIQUE.
/// (`ruled` puts any other constraint, a FOREIGN KEY too, in the entry as a `Key`; `broken` asks a UNIQUE alone.)
#[derive(Clone)]
pub(crate) enum Rule {
    NotNull(String),
    Check(String, String),
    Key(Constraint),
}

/// The one SELECT that finds the rows of `from` (the table, or a subquery of its rows called by its short name: a CHECK may say `t.c`)
/// that break `rule`: a count for a NOT NULL or a CHECK, the first key two rows give for a UNIQUE.
fn asked(from: &str, rule: &Rule) -> String {
    match rule {
        Rule::NotNull(column) => format!("SELECT count(*) AS n FROM {from} WHERE \"{}\" IS NULL", column.replace('"', "\"\"")),
        Rule::Check(_, cond) => format!("SELECT count(*) AS n FROM {from} WHERE NOT ({cond})"),
        Rule::Key(c) => {
            let columns = crate::over::in_table(&c.columns);
            let given = columns.iter().map(|k| format!("{k} IS NOT NULL")).collect::<Vec<_>>().join(" AND ");
            let cols = columns.join(", ");
            format!("SELECT {cols} FROM {from} WHERE {given} GROUP BY {cols} HAVING count(*) > 1 LIMIT 1")
        }
    }
}

/// The refusal for the rows of `from` as of `at` that break `rule` (`asked`, read as every row: `run`, with `batches` registered),
/// or None. Named after `table`, as the rule is.
pub(crate) async fn broken(lake: &Lake, table: &str, from: &str, rule: &Rule, at: u64, batches: &[(String, RecordBatch)]) -> Result<Option<anyhow::Error>> {
    let found = run(lake, &asked(from, rule), at, batches).await?;
    Ok(match rule {
        Rule::NotNull(column) => match count_of(&found) {
            0 => None,
            n => {
                let e = crate::codes::coded("23502", format!("column \"{column}\" of relation \"{table}\" contains null values ({n} rows): UPDATE {table} SET {column} = … WHERE {column} IS NULL first"));
                Some(crate::codes::About::column(table, column).on(e))
            }
        },
        Rule::Check(name, _) => match count_of(&found) {
            0 => None,
            n => {
                let e = crate::codes::Violation(format!("check constraint \"{name}\" of relation \"{table}\" is violated by {n} row{}", if n == 1 { "" } else { "s" }), "23514");
                Some(About::constraint(table, name).on(e.into()))
            }
        },
        Rule::Key(c) => found.iter().find(|b| b.num_rows() > 0).map(|b| duplicated(table, &c.name, &c.columns, shown(b.columns(), 0))),
    })
}

/// `rule` made to the table's entry `m` in memory, which the caller writes: a NOT NULL sets its column, a CHECK is added, a constraint
/// is put in with its columns as the lake names them (`stored_of`). A name taken is refused, and a CHECK that isn't of one row; no row
/// is looked at here (`broken`).
pub(crate) fn ruled(table: &str, m: &mut TableMeta, rule: &Rule) -> Result<()> {
    match rule {
        Rule::NotNull(column) => {
            let stored = crate::defaults::column_of(table, m, column)?;
            m.set_not_null(&stored, true);
        }
        Rule::Check(name, cond) => {
            if let Some(e) = crate::rules::not_a_row_rule(cond, "check constraint") {
                return Err(e.context(format!("CONSTRAINT {name}")));
            }
            ensure!(!taken(table, m, name), name_taken(table, name, false));
            m.checks.push((name.clone(), cond.clone()));
        }
        Rule::Key(c) => {
            ensure!(!taken(table, m, &c.name), name_taken(table, &c.name, c.is_checked_unique() && index_named(table, m, &c.name)));
            let columns = stored_of(table, m, &c.columns)?;
            crate::over::planned(m, c)?;
            m.constraints.push(Constraint { columns, ..c.clone() });
        }
    }
    Ok(())
}

/// Takes the constraint, check or expectation `name` off `m` in memory, which the caller writes. None: there is none of that name;
/// else the tables whose whole-table running totals go with it (`whole::gone`).
pub(crate) fn unruled(m: &mut TableMeta, name: &str) -> Option<Vec<String>> {
    let before = m.constraints.len() + m.checks.len() + m.expect.len();
    m.constraints.retain(|c| c.name != name);
    m.checks.retain(|(c, _)| *c != name);
    m.unproven.retain(|(c, _)| *c != name); // (a CHECK not yet proved goes with its mark)
    let had = m.expect.clone();
    m.expect.retain(|e| e.name != name); // (its counts stay under its id: added again, it counts from 0)
    (m.constraints.len() + m.checks.len() + m.expect.len() != before).then(|| crate::rules::whole::gone(&had, &m.expect))
}

/// The rules `m` (a table's entry as a COMMIT or an ALTER leaves it) has that `now` (the lake's) hasn't, by SQL's names: a NOT NULL on a
/// column `now` doesn't hold so, a CHECK it hasn't, an enforced UNIQUE it hasn't. Compared by stored column, which a rename keeps: a rule
/// the lake already has is never looked at again, and one of the same words over a column that took another's name is; one `m` dropped
/// again is in neither.
pub(crate) fn rules_new(m: &TableMeta, now: &TableMeta) -> Vec<Rule> {
    let nulls = m.live().filter(|(s, _, _)| m.col(s).is_some_and(|c| c.not_null) && !now.col(s).is_some_and(|c| c.not_null)).map(|(_, n, _)| Rule::NotNull(n.to_string()));
    let stored = |t: &TableMeta, e: &str| crate::rules::alter::check_by_stored(e, t.live().map(|(s, n, _)| (n, s)));
    // (a NOT VALID CHECK is no rule whose rows are looked at here: VALIDATE looks at them. One `now` has unproven is not there already)
    let checks = m.checks.iter().filter(|(n, _)| m.check_unproven(n).is_none()).filter(|(n, e)| !now.checks.iter().any(|(on, oe)| on == n && stored(now, oe) == stored(m, e) && now.check_unproven(n).is_none())).map(|(n, e)| Rule::Check(n.clone(), e.clone()));
    let uniques = m.constraints.iter().filter(|c| c.is_checked_unique() && !now.constraints.iter().any(|o| o.is_checked_unique() && o.name == c.name && crate::over::by_stored(o, now) == crate::over::by_stored(c, m))).map(|c| {
        let columns = c.columns.iter().map(|s| m.name_of(s).to_string()).collect();
        Rule::Key(Constraint { columns, ..c.clone() })
    });
    nulls.chain(checks).chain(uniques).collect()
}

/// Whether the rows of table `name` meet `rules` (`rules_new`) as of `at`: the lake's rows (`now`; None for a table made here, which has
/// none), but without those `own` takes away (old, then new), and with those it puts (`links::side_of`), which the statements checked as
/// they wrote them. Its refusal for the first rule a row breaks. `then` is the entry the rules are on, as the commit leaves it.
pub(crate) async fn rules_met(lake: &Lake, name: &str, now: Option<&TableMeta>, then: &Arc<TableMeta>, rules: &[Rule], own: Option<&(Vec<RecordBatch>, Vec<RecordBatch>)>, at: u64) -> Result<Option<anyhow::Error>> {
    let short = crate::text::split(name).1.to_string();
    for rule in rules {
        let (cols, unique) = match rule {
            Rule::NotNull(c) => (vec![c.clone()], false),
            Rule::Check(_, cond) => (then.live().filter(|(_, n, _)| crate::rules::alter::check_reads(cond, n)).map(|(_, n, _)| n.to_string()).collect::<Vec<String>>(), false),
            Rule::Key(c) => (crate::over::reads(c).to_vec(), true),
        };
        // (a CHECK that reads no column still needs one to be looked at: its first)
        let cols: Vec<String> = match cols.is_empty() {
            true => then.live().take(1).map(|(_, n, _)| n.to_string()).collect(),
            false => cols,
        };
        let side = match unique {
            true => crate::links::side_of(name, now, then, &cols, false, own, "c")?,
            false => crate::links::there(name, now, then, &cols, true, own, "c")?,
        };
        let Some((sql, batches)) = side else { continue };
        // (the rows under SQL's names, as `broken`'s SELECT reads them: a CHECK may say `t.c`)
        let select = cols.iter().enumerate().map(|(i, c)| format!("k{i} AS {}", quoted(c))).collect::<Vec<_>>().join(", ");
        let from = format!("(SELECT {select} FROM ({sql}) AS s) AS {}", quoted(&short));
        if let Some(e) = broken(lake, name, &from, rule, at, &batches).await? {
            return Ok(Some(e));
        }
    }
    Ok(None)
}

/// The stored names of a constraint's columns, given by SQL's names in `m`.
fn stored_of(table: &str, m: &TableMeta, names: &[String]) -> Result<Vec<String>> {
    let of = |n: &String| m.stored(n).or_else(|| crate::over::is_computed(n).then_some(n.as_str())).map(str::to_string);
    names.iter().map(|n| of(n).ok_or_else(|| anyhow::anyhow!("column \"{n}\" of relation \"{table}\" does not exist"))).collect()
}

/// Is `n` what the key of `table` is called.
pub(crate) fn is_key(table: &str, m: &TableMeta, n: &str) -> bool { !m.key.is_empty() && m.key_called(table) == n }

/// Is `n` the name of one that is an index in Postgres, whose name is a relation's: the key's, an enforced UNIQUE's.
pub(crate) fn index_named(table: &str, m: &TableMeta, n: &str) -> bool { is_key(table, m, n) || m.constraints.iter().any(|c| c.name == n && c.is_checked_unique()) }

/// The names a table's own indexes have in the lake: its key's, its enforced UNIQUEs'.
pub(crate) fn index_names(table: &str, m: &TableMeta) -> Vec<String> {
    let key = (!m.key.is_empty()).then(|| m.key_called(table));
    let names = key.into_iter().chain(m.constraints.iter().filter(|c| c.is_checked_unique()).map(|c| c.name.clone()));
    names.map(|n| crate::text::join(crate::text::split(table).0, &n)).collect()
}

/// `c`, a UNIQUE to be added to `table` (its entry `m`), by the name its index has among the relations' (`names`): given none, it
/// takes Postgres's, numbered while that is taken. Whether a relation has its name already, for one said IF NOT EXISTS; without
/// that it is refused.
pub(crate) async fn unique_named(lake: &Lake, table: &str, m: &TableMeta, c: &mut Constraint, if_not_exists: bool, names: &crate::index::Names) -> Result<bool> {
    let (schema, short) = crate::text::split(table);
    if c.name.is_empty() {
        let base = crate::text::join(schema, &format!("{short}_{}_{}", c.columns.iter().map(|c| crate::over::word(c)).collect::<Vec<_>>().join("_"), if c.index { "idx" } else { "key" }));
        let free = names.free(lake, &base, &|n| taken(table, m, crate::text::split(n).1)).await?;
        c.name = crate::text::split(&free).1.to_string();
        return Ok(false);
    }
    let there = names.taken(lake, &crate::text::join(schema, &c.name)).await?;
    ensure!(!there || if_not_exists, name_taken(table, &c.name, true));
    Ok(there)
}

/// The refusal (42704) of an ALTER of a constraint `name` that `table` has none of.
pub(crate) fn no_constraint(table: &str, name: &str) -> anyhow::Error {
    crate::codes::coded("42704", format!("constraint \"{name}\" of relation \"{}\" does not exist", table.rsplit('.').next().unwrap_or(table)))
}

/// A DROP CONSTRAINT of a name that `table` has no constraint of: a notice under IF EXISTS, else refused.
pub(crate) fn none_dropped(table: &str, name: &str, if_exists: bool) -> Result<serde_json::Value> {
    let none = no_constraint(table, name);
    match if_exists {
        true => Ok(serde_json::json!({"table": table, "constraint": name, "exists": false, "notice": format!("{}, skipping", crate::codes::words(&none))})),
        false => Err(none),
    }
}

/// Is `n` the name of one of a table's constraints or checks, its key's among them.
pub(crate) fn taken(table: &str, m: &TableMeta, n: &str) -> bool {
    is_key(table, m, n) || m.constraints.iter().any(|c| c.name == n) || m.checks.iter().any(|(c, _)| c == n) || m.expect.iter().any(|e| e.name == n)
}

/// The name of `e`, a rule an ALTER adds to `table` (its entry `m`): its own, or the one a check given none gets (`rules::check_name`).
pub(crate) fn rule_name(table: &str, m: &TableMeta, e: &crate::rules::Expect) -> String {
    match e.name.is_empty() {
        true => crate::rules::check_name(table.rsplit('.').next().unwrap_or(table), &e.check, e.on, &|n| taken(table, m, n)),
        false => e.name.clone(),
    }
}

/// What an ADD … IF NOT EXISTS (`CREATE UNIQUE INDEX IF NOT EXISTS`) answers where `table` has one of the name.
pub(crate) fn there_already(table: &str, name: &str) -> serde_json::Value {
    serde_json::json!({"table": table, "constraint": name, "exists": true, "notice": format!("relation \"{name}\" already exists, skipping")})
}

/// A plain CHECK (an `AddRule` that fails a write) or a UNIQUE given no name, named on the node that runs the ALTER, from its catalog
/// (`rules::check_name`, `unique_named`), as the change every leader reads, one from before it could be nameless too. A name taken
/// meanwhile is the leader's to refuse (`apply`); an attached lake's table is named by its own leader.
pub async fn named_here(lake: &Lake, d: &mut crate::ddl::Ddl) -> Result<()> {
    // (a link added here asks the format first, as `create_spec` asks for a CREATE's: a leader from before would keep it unchecked)
    if let crate::ddl::Ddl::Constraint { change: Change::Add(k, _), .. } = &*d {
        crate::links::permanent(k)?;
        if k.on.is_some() {
            links_format(lake, k.is_held_link()).await?;
        }
    }
    // (an ALTER that makes a link enforced asks the format an enforced key needs, as an ADD does)
    if let crate::ddl::Ddl::Constraint { change: Change::Alter { enforced: Some(true), .. }, .. } = &*d {
        links_format(lake, true).await?;
    }
    let crate::ddl::Ddl::Constraint { table, change } = d else { return Ok(()) };
    let nameless = match &*change {
        Change::AddRule(e) => e.on == crate::rules::OnViolation::Fail && e.name.is_empty(),
        Change::AddUnproven(name, _) => name.is_empty(),
        Change::Add(c, _) => c.name.is_empty(),
        _ => false,
    };
    if !nameless {
        return Ok(());
    }
    let (None, name) = crate::ddl::resolve(lake, table).await? else { return Ok(()) };
    let Some(m) = lake.cat.get::<TableMeta>(&crate::store::table_key(&name)).await? else { return Ok(()) };
    match change {
        Change::Add(c, _) => {
            unique_named(lake, &name, &m, c, false, &Default::default()).await?;
        }
        other => *other = named_check(&name, &m, other.clone()),
    }
    Ok(())
}

/// A check that keeps or leaves out a row (`e`, named) added to `table` (its entry `m`): checked as a new table's are
/// (`rules::create::rules_of`), given its id, and committed with the tables its findings go to, the lake moved to the format
/// that knows it first. The rows already there stay: the answer names the condition that counts those that break it
/// (`breaking`, which the node that ran it says in a notice, outside this lock: `write::ddl_listed`).
async fn added_rule(lake: &Lake, table: &str, mut m: TableMeta, mut e: crate::rules::Expect) -> Result<serde_json::Value> {
    let columns: Vec<(String, String)> = m.logical().columns().map(|(c, t)| (c.to_string(), t.to_string())).collect();
    e.id = String::new(); // (its own, new: added again under its name, it counts from 0)
    crate::rules::create::rules_of(table, &columns, &m.checks, &m.constraints, std::slice::from_mut(&mut e), !m.key.is_empty())?;
    crate::format::require(lake, crate::rules::whole::format(std::slice::from_ref(&e)), "a table's EXPECT or ON VIOLATION DROP ROW checks").await?;
    // (a whole-table rule's totals start at the rows there, read with no write to the table in flight: held to the commit)
    let closed = match crate::rules::whole::is_whole(&e) {
        true => Some(crate::locks::close(lake, &[table.to_string()]).await?),
        false => None,
    };
    let mut puts = crate::views::checked_tables(lake, std::slice::from_ref(&e), m.retention_secs, None).await?;
    puts.extend(crate::views::rule_table(lake, &e, &m.to_rules()?.schema, Some(table)).await?);
    let out = match closed.is_some() {
        true => serde_json::json!({"table": table, "constraint": e.name, "holding": format!("({}) IS NOT FALSE", e.check)}), // (a whole-table rule: does it hold)
        false => serde_json::json!({"table": table, "constraint": e.name, "breaking": format!("({}) IS FALSE", e.check)}),
    };
    m.expect.push(e);
    puts.push((crate::store::table_key(table), crate::store::json(&m)));
    lake.cat.commit(puts, &[]).await?;
    Ok(out)
}

/// `CREATE UNIQUE INDEX [IF NOT EXISTS] [name] ON t (column, …)`, as ORMs write a UNIQUE (Prisma's
/// `@unique`, Rails' `unique: true`): the same constraint, named as Postgres names an index.
pub fn unique_index(c: &ast::CreateIndex) -> Result<crate::ddl::Ddl> {
    let what = "a unique index is a UNIQUE constraint, with no INCLUDE, NULLS NOT DISTINCT or method but btree";
    let using = c.using.as_ref().map(|u| u.to_string().to_lowercase());
    ensure!(c.include.is_empty() && using.as_deref().is_none_or(|u| u == "btree") && c.with.is_empty() && !c.nulls_distinct.is_some_and(|d| !d), "CREATE UNIQUE INDEX: {what}");
    let table = crate::text::object(&c.table_name);
    let keys = c.columns.iter().map(|k| match k.operator_class {
        None => Ok(k.column.expr.clone()),
        Some(_) => bail!("CREATE UNIQUE INDEX … ({}): {what}, and no operator class", k.column.expr),
    }).collect::<Result<Vec<_>>>()?;
    keys.iter().chain(&c.predicate).try_for_each(|e| crate::over::of_table(e, &table))?;
    let (columns, over) = crate::over::unique(&keys, c.predicate.as_ref(), &table)?;
    let name = c.name.as_ref().map(|n| crate::text::object(n).rsplit('.').next().unwrap_or_default().to_string()).unwrap_or_default(); // (none given: `unique_named`)
    let constraint = Constraint { name, kind: Kind::Unique, columns, references: None, enforced: true, on: None, full: false, index: true, id: String::new(), held: Default::default(), over };
    Ok(crate::ddl::Ddl::Constraint { table, change: Change::Add(constraint, c.if_not_exists) })
}

/// The table in `schema` whose UNIQUE or key is called `name`, if one is: what `DROP INDEX` and `ALTER INDEX … RENAME` name when no
/// index has the name, since Postgres keeps an index of it for each.
pub async fn index_of(lake: &Lake, schema: &str, name: &str) -> Result<Option<String>> {
    for (table, m) in crate::store::TABLES.all(&lake.cat).await? {
        if crate::text::split(&table).0 == schema && (is_key(&table, &m, name) || m.constraints.iter().any(|c| c.name == name && c.kind == Kind::Unique)) {
            return Ok(Some(table));
        }
    }
    Ok(None)
}

/// A dropped column's constraints go with it, as in Postgres (`m` as stored).
pub fn without_column(m: &mut TableMeta, stored: &str) {
    let named = m.name_of(stored).to_string();
    m.constraints.retain(|c| !c.columns.iter().any(|s| s == stored) && c.over.as_ref().is_none_or(|over| !over.reads.contains(&named)));
}

// ---------------------------------------------------------------- the loading doors

/// The lock every change of a lake takes, as its node's `App` holds it: `change::run` takes that lock for every change
/// of the lake, so a checked append takes it too. `server::router` lends it (`share_lock`). The lake keeps its own
/// lock, so two lakes in one process never share one.
#[derive(Default)]
pub struct ChangeLock(std::sync::Mutex<Option<Arc<crate::lake_lock::LakeLock>>>);

impl crate::lake_state::LakeState for ChangeLock {
    const NAME: &'static str = "change_lock";
    const ABOUT: &'static str = "the lock every change of it takes, lent by its node's App (a checked append takes it too)";
    fn make() -> Self { ChangeLock::default() }
}

/// This node's checked appends, one at a time: each is answered before the next is sent, so a
/// producer's pipelined batches reach the leader in the order they were queued (invariant 29).
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Lend `lake` its node's lock (`server::router` does, with its app's lock of that same lake).
pub fn share_lock(lake: &Arc<Lake>, lock: Arc<crate::lake_lock::LakeLock>) {
    if let Ok(c) = lake.state::<ChangeLock>() {
        *c.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(lock);
    }
}

/// The lock lent for this lake, if its node's router has been made.
pub(crate) fn lock_of(lake: &Lake) -> Option<Arc<crate::lake_lock::LakeLock>> {
    let c = lake.state::<ChangeLock>().ok()?;
    let found = c.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
    found
}

/// An append a loading door queues, for a table with an enforced UNIQUE, one GROUP BY views join, or a keyed table views kept from
/// each change follow (`log::routed`; `Log::queued` calls
/// this in place of its own path, which such a table's rows never take, once it has checked the rows). The future answers once the leader has
/// committed the rows (`leader`), or refused them. The guard of `TURN` is taken when the future is first polled: a
/// producer that awaits its batches in order (Flight, Kafka) sends them in order, one answered before the next goes.
/// `also`: the rows its checks derived (`log::Append::also`), committed with it. `by`: what its node worked the rows out by.
/// `meta`: the table's entry the log checked them by, which its keys are looked up by (`txn::found_in`): a table no view takes
/// rows back from reads no entry for it.
pub fn queue(lake: Arc<Lake>, meta: Arc<TableMeta>, table: String, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: WorkedBy) -> Result<impl Future<Output = Result<Ack>> + use<>> {
    crate::metrics::add(&lake.node.metrics.rows_in, batch.num_rows() as u64);
    let to = lake.to.get().cloned().ok_or_else(|| anyhow::anyhow!("no leader for {table} yet"))?;
    let alone = src.keys.is_some_and(|k| k.alone);
    Ok(async move {
        match to {
            To::Local(seq) => {
                // (in line for its turn from its first poll, as ever; its keys looked up meanwhile, while the batches ahead commit)
                let (_turn, found) = futures::join!(turn(alone), crate::txn::found_in(&lake, &table, &meta, &batch)); // (held until the answer)
                leader_with(lake, seq, table, src, batch, also, by, found).await
            }
            To::Leader(addr, _, _) => {
                let _turn = turn(alone).await; // (held until the answer)
                send(&lake.node, &addr, &table, &src, &batch, &also, &by).await
            }
        }
    })
}

/// The turn `queue` takes for a door's batch. A statement's rows (`alone`) take none: they are not in a producer's order, and
/// the leader lands them as they come (`landed_alone`), so one met and waiting here would hold up the producer's next batch.
async fn turn(alone: bool) -> Option<tokio::sync::MutexGuard<'static, ()>> {
    match alone {
        true => None,
        false => Some(TURN.lock().await),
    }
}

/// `queue`, as the log hands it a routed write (`log::Checks::routed`).
pub fn routed(lake: Arc<Lake>, meta: Arc<TableMeta>, table: String, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: WorkedBy) -> Result<futures::future::BoxFuture<'static, Result<Ack>>> { Ok(Box::pin(queue(lake, meta, table, src, batch, also, by)?)) }

/// Leader: a checked append, under the lake's lock. The work runs in a task of its own, so a request
/// that goes away mid-way still holds the lock until its commit is in: the next check then sees the
/// rows (a dropped future would release the lock with the commit still on its way). The rows a keyed table's batch replaces
/// are looked up before the lock (`txn::found_before`), while other nodes' batches commit.
pub async fn leader(lake: Arc<Lake>, seq: Arc<Sequencer>, table: String, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: WorkedBy) -> Result<Ack> {
    let found = crate::txn::found_before(&lake, &table, &batch).await;
    leader_with(lake, seq, table, src, batch, also, by, found).await
}

/// `leader`, with what the batch's keys found before the lock (`found`).
#[allow(clippy::too_many_arguments)]
async fn leader_with(lake: Arc<Lake>, seq: Arc<Sequencer>, table: String, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: WorkedBy, found: Option<crate::txn::Found>) -> Result<Ack> {
    let node = lake.node.clone();
    let alone = lands_alone(&lake, &table, &src).await?;
    // (the check is the node's own work, whoever's rows: a UNIQUE or a key reads every row, granted or not)
    let work = crate::landing::carried(async move { // (its statement waits for it: the commit in it is the statement's)
        if alone {
            return landed_alone(&lake, &seq, &table, src, batch, also, &by).await; // (no lake lock: a big INSERT's leader lands it itself)
        }
        // (no lock yet: this process's router isn't made, so the node is still starting; a retry reaches it)
        let lock = lock_of(&lake).ok_or_else(|| anyhow::anyhow!("{table}: the node is still starting, catching up with its leader: try again"))?;
        let rows = batch.num_rows() + also.iter().map(|(_, b)| b.num_rows()).sum::<usize>();
        seq.paced(&lake, rows as u64).await;
        let beside = match rows <= crate::together::FEW {
            true => lake.cat.meta(&crate::store::table_key(&table)).await?.map(|m| (vec![table.clone()], if closes(&m) { vec![table.clone()] } else { vec![] })),
            false => None,
        };
        let found = std::sync::Mutex::new(found);
        crate::together::in_turn(&lake, &lock, beside, || {
            let found = found.lock().unwrap_or_else(|e| e.into_inner()).take(); // (run again, they are looked up)
            // (its views' reworks: `views::derive`)
            crate::views::LOCKED.scope(true, append(&lake, &seq, &table, src.clone(), batch.clone(), also.clone(), &by, found))
        }).await
    });
    let task = node.tasks.spawn_node(crate::spawns::Vital::Own, crate::panics::door(&node, work));
    match task.await {
        Ok(Ok(ack)) => ack,
        Ok(Err(panic)) => Err(anyhow::anyhow!(panic)),
        Err(e) => Err(anyhow::anyhow!(e)),
    }
}

/// Whether the leader lands a checked append itself, without the lake's lock (`landed_alone`): a statement's rows that were met
/// before (`Looked::alone`), into a table the log doesn't route (`log::routed`). A routed table's rows keep their lock.
async fn lands_alone(lake: &Lake, table: &str, src: &Src) -> Result<bool> {
    if !src.keys.is_some_and(|k| k.alone) {
        return Ok(false);
    }
    Ok(!lake.cat.meta(&crate::store::table_key(table)).await?.is_some_and(|m| crate::log::routed(&m)))
}

/// A keyed write's rows, landed by the leader alone (`Looked::alone`): the keys are looked up again as of the commit they were
/// last looked up at, and the rows are written only if no commit since wrote one of them. Under a hold of the table's appends
/// (`Sequencer::alone`), so no other row of the table comes in meanwhile, and without the lake's lock, which a tiering pass that is
/// behind holds through its folds: a big INSERT waits for no one. The sequencer refuses what its producer sent as stale, a duplicate or a
/// move, as it does an unchecked flush. A DDL holding the table sends it back: it is tried again, after a pause that doubles.
async fn landed_alone(lake: &Lake, seq: &Sequencer, table: &str, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: &WorkedBy) -> Result<Ack> {
    let mut waits: u32 = 0;
    loop {
        match land_once(lake, seq, table, src.clone(), batch.clone(), also.clone(), by).await? {
            Some(ack) => return Ok(ack),
            // (the hold is let go before this: a DDL that holds the table may be waiting for it)
            None => {
                tokio::time::sleep(std::time::Duration::from_millis(10 << waits.min(6))).await;
                waits += 1;
            }
        }
    }
}

/// One try of `landed_alone`, from the table's entry as it is now: `None` when the flush is sent back for a DDL (`Retry` with
/// nothing to say), and the caller goes again. Packing uploads a big INSERT's rows, so it is done before the hold.
async fn land_once(lake: &Lake, seq: &Sequencer, table: &str, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: &WorkedBy) -> Result<Option<Ack>> {
    let looked = src.keys.ok_or_else(|| anyhow::anyhow!("{table}: a write landed alone with no keys looked up"))?;
    let to = lake.to.get().cloned().ok_or_else(|| anyhow::anyhow!("no leader for {table} yet"))?;
    let meta = match lake.cat.meta(&crate::store::table_key(table)).await? {
        Some(m) if src.takes(&m) => m,
        None if src.for_table.is_none() => anyhow::bail!("no table {table}"),
        _ => return Err(crate::codes::coded("40001", crate::log::gone(table))), // (made for another table that had the name, or for one dropped since)
    };
    let rules = meta.rules()?;
    let logical = meta.logical_ref();
    // (the rows are checked again, as `log::queued` checks them: the table may have changed since its node checked them)
    let rows = crate::rules::logged(&rules, table, batch)?;
    let mut a = crate::log::Append {
        table: table.into(),
        src: src.clone(),
        batch: rows.clone(),
        ack: tokio::sync::oneshot::channel().0,
        placed: by.placed,
        rules: by.rules.clone().map(|ids| crate::log::Against { ids, held: meta.held_to(), parents: by.parents.clone(), locked: None }),
        also,
        followed: None,
    };
    crate::log::stamp(lake, &to, std::slice::from_mut(&mut a)).await?;
    let mut f = crate::log::pack(lake, std::slice::from_ref(&a)).await?;
    let _alone = seq.alone(&[table.to_string()]).await?;
    let mut at = looked.at;
    loop {
        // (the look is as of `now`, read before the rows are looked at: a commit after it is met below, as the sequencer's look
        // finds it, and looked up again from `now`)
        let now = lake.visible();
        if crate::txn::written_since(lake, table, &logical, at, std::iter::once(&rows)).await? || !crate::txn::log_since(lake, table, at).await? {
            return Ok(Some(Ack { met: true, ..Default::default() }));
        }
        at = now;
        set_looked_at(&mut f.parts, at);
        // (the flush is sent again as it is: its upload is not made twice)
        let sent = crate::log::Flush { path: f.path.clone(), parts: f.parts.clone(), data: f.data.clone(), packed: f.packed, made_by: f.made_by.clone(), alone: true, ..Default::default() };
        let ack = match seq.submit(sent).await? {
            Outcome::Acks(acks) => acks.first().copied().ok_or_else(|| anyhow::anyhow!("no answer from the sequencer for {table}"))?,
            Outcome::Retry(list) if list.is_empty() => return Ok(None),
            Outcome::Retry(list) => list.iter().find(|(i, _)| *i == 0).map(|(_, ack)| *ack).ok_or_else(|| anyhow::anyhow!("no answer from the sequencer for {table}"))?,
            Outcome::Refused(why) => anyhow::bail!(why),
        };
        if ack.met {
            continue; // (a row came in after `now` while the flush waited: looked up again from `now`, in the same hold)
        }
        return crate::log::answer(&a, ack).map(Some).map_err(|r| r.told(&src.producer));
    }
}

/// Sets the keys' look of a flush's first part (a keyed write's, `landed_alone`) to `at`.
fn set_looked_at(parts: &mut [crate::log::Part], at: u64) {
    if let Some(keys) = parts.first_mut().and_then(|p| p.src.as_mut()).and_then(|s| s.keys.as_mut()) {
        keys.at = at;
    }
}

/// Does a checked append close its table to the changes in flight as it looks at it (`append`)?
fn closes(meta: &TableMeta) -> bool { meta.enforced() && !meta.key.is_empty() }

/// The leader's part of a checked append, under the lock. A batch its producer already committed is a
/// duplicate (the sequencer's own test: `log::commit`), answered before any check; a `prev` that
/// doesn't match is a conflict, as the sequencer answers it. Otherwise the rows are checked against
/// the table (`change::appends` runs `rules::checked` and `constraints::check`) and committed as one flush whose
/// table append carries the producer's seq, so the sequencer's progress moves with the rows.
#[allow(clippy::too_many_arguments)]
async fn append(lake: &Lake, seq: &Sequencer, table: &str, src: Src, batch: RecordBatch, also: Vec<(String, RecordBatch)>, by: &WorkedBy, found: Option<crate::txn::Found>) -> Result<Ack> {
    let meta = match lake.cat.meta(&crate::store::table_key(table)).await? {
        Some(m) if src.takes(&m) => m,
        None if src.for_table.is_none() => bail!("no table {table}"),
        _ => return Err(crate::codes::coded("40001", crate::log::gone(table))), // (made for another table that had the name, or for one dropped since)
    };
    if !src.producer.is_empty() {
        let last = lake.cat.get::<u64>(&crate::store::producer_key(&crate::log::mark_name(&src, &meta))).await?.unwrap_or(0);
        match src.stands(last) {
            Stands::In => return Ok(Ack { duplicate: true, ..Default::default() }),
            Stands::Early => return Ok(Ack { conflict: true, ..Default::default() }),
            Stands::Next(_) => {}
        }
    }
    // (rows its node checked against other rules than the table has now, as a node that hadn't seen an ALTER yet: what
    // those checks found is theirs, and a rule added since never met the rows. Refused as the log refuses a stale part,
    // `log::stale`: the writer sends them again, checked against the table as it is then)
    if by.rules.as_ref().is_some_and(|ids| !meta.rule_ids().eq(ids.iter().map(String::as_str))) {
        return Err(crate::codes::coded("40001", crate::log::stale(table)));
    }
    if by.placed.is_some_and(|placed| !meta.places(placed)) {
        return Err(crate::codes::coded("40001", crate::log::moved(table))); // (its columns moved since its node put the values in them)
    }
    // (a table GROUP BY views join: they work the groups its rows touch out again in its commit, as for an INSERT: M18b2)
    if meta.looked_up && batch.num_rows() > 0 {
        crate::views::can_follow_joined(lake, table).await?;
        if let Some(v) = crate::views::filling(lake, table).await? {
            return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {table}'s rows: send them again once it is (in a moment)")));
        }
    }
    // (the changes in flight of rows whose UNIQUEs they leave as they are land before this looks: one that lands after it would bring
    // back a value this takes away, ADR-187)
    let _gate = match closes(&meta) && !crate::together::closed(table)? {
        true => Some(crate::locks::close(lake, &[table.to_string()]).await?),
        false => None,
    };
    // (a keyed table views kept from each change follow: the rows of its batch's keys, which its rows replace and the views take
    // back, `change::appends`: keyed views B3. Looked up before the lock, brought up to it from the log since: `txn::replaced_since`)
    // (and one whose enforced UNIQUE a FOREIGN KEY names: the values its rows take away are looked for below)
    let keeps = meta.kept_for.is_some() && meta.enforced();
    let (mut old, mut own) = (vec![], crate::links::Own::new());
    if (meta.taken_back || keeps) && !meta.key.is_empty() && batch.num_rows() > 0 {
        let replaced = crate::txn::replaced_since(lake, table, &meta.logical_ref(), &batch, found).await?;
        if keeps {
            own.insert(table.to_string(), crate::links::as_kept(&meta, &replaced, std::slice::from_ref(&batch))?);
            // (a table that names itself: its node held a row by any row of the batch, one that a later row of its key replaces too)
            crate::links::again(lake, &own, &|t, l| l.parent == t).await?;
        }
        if meta.taken_back {
            old = replaced;
            if old.iter().any(|b| b.num_rows() > 0) {
                crate::views::can_follow(lake, table).await?;
                if let Some(v) = crate::views::filling(lake, table).await? {
                    return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {table}'s rows: send them again once it is (in a moment)")));
                }
            }
        }
    }
    // (an empty batch still moves its producer's seq: `change::appends` has nothing to append for it)
    let mut pending = match batch.num_rows() {
        0 => vec![Append { table: table.into(), src: src.clone(), batch: RecordBatch::new_empty(crate::answer::schema(&meta.logical_columns())?), ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None }],
        _ => crate::change::appends(lake, seq, table, &meta, old, vec![batch], "", false, crate::change::Looked::No, None, None).await?.0, // (a loader's rows: upserts)
    };
    let table_append = pending.first_mut().ok_or_else(|| anyhow::anyhow!("no rows for {table}"))?;
    table_append.src = src;
    table_append.also = also; // (its checks' counts and rows left out: with its rows, out with them if a duplicate)
    table_append.rules = crate::log::Against::read_at(by.parents.clone()); // (as of which commits its node read them: `Part::parents`)
    // (the keys it takes from a table that enforced FOREIGN KEYs name: refused while a row names one; a child's rows that came
    // since send it back to look again, as a flush's `children` says)
    let let_go = crate::links::LetGo::of(lake, own, &[], &Default::default()).await?;
    let seen = lake.visible();
    let_go.check(lake, seen, &Default::default()).await?;
    let with = |seen: u64| crate::change::With { children: let_go.read(seen), lets_go: let_go.parents(), ..Default::default() };
    let mut outcome = crate::change::submit_with(lake, seq, &pending, &with(seen)).await?;
    if crate::change::overtaken(&outcome) {
        // (a child took rows since: looked for among them, the next ones waiting)
        let _paused = seq.pause(&let_go.children()).await?;
        let now = lake.visible();
        let_go.check(lake, now, &let_go.marks(seen)).await?;
        outcome = crate::change::submit_with(lake, seq, &pending, &with(now)).await?;
    }
    let answer = match outcome {
        Outcome::Acks(acks) => acks.first().copied(),
        Outcome::Retry(retried) => retried.iter().find(|(i, _)| *i == 0).map(|(_, a)| *a),
        Outcome::Refused(why) => bail!(why),
    };
    let ack = answer.ok_or_else(|| anyhow::anyhow!("no answer from the sequencer for {table}"))?;
    ensure!(!ack.gone, "no table {table}"); // (renamed or dropped as it was sent)
    if ack.stale || ack.behind {
        return Err(crate::codes::coded("40001", crate::log::stale(table))); // (sent back: answered as written, its rows would be lost)
    }
    Ok(ack)
}

/// The SQLSTATEs a checked append's leader answers with: the errors `leader` raises (a duplicate, a
/// CHECK, NOT NULL, an enum label, a table gone, a conflict, a parent's key a child names (23503), a feature refused by name
/// (0A000)). Any other code is read back from the
/// leader's words, as `codes::of` reads them there.
const ANSWERS: [&str; 8] = ["23505", "23514", "23502", "22P02", "42P01", "40001", "23503", "0A000"];

/// A checked append to the leader over HTTP (`/cluster/checked`). A refusal is the leader's own words
/// with the SQLSTATE its `x-pondra-sqlstate` header carries (`server::E` writes it), so a client on
/// this node sees exactly what a client on the leader sees.
async fn send(node: &crate::node_state::NodeState, addr: &str, table: &str, src: &Src, batch: &RecordBatch, also: &[(String, RecordBatch)], by: &WorkedBy) -> Result<Ack> {
    let write = crate::calls::Call::post("/cluster/checked", encode(table, src, batch, also, by)?);
    let res = crate::log::ask_leader(node, addr, write, || src.producer.clone()).await?;
    if res.ok() {
        return Ok(res.json().await?);
    }
    let code = res.sqlstate.as_deref().and_then(|c| ANSWERS.into_iter().find(|a| *a == c));
    let about = res.headers.get(crate::codes::ABOUT).cloned();
    // (a leader whose answer to a statement's rows was lost, or who may have landed them: as a flush's answer lost is, so the
    // statement's key locks wait for their lease, `log::unanswered`)
    let lost = matches!(res.sqlstate.as_deref(), Some("40003" | "08006"));
    let text = res.text().await?;
    if lost {
        return Err(crate::log::Refusal { why: text, lost: true }.told(&src.producer));
    }
    let e = match code {
        Some(code) => crate::codes::coded(code, text),
        None => anyhow::anyhow!(text),
    };
    Err(crate::codes::about_said(e, about.as_ref().map(|a| a.as_bytes())))
}

/// A checked append as the leader is sent it: u32 header length | JSON (table, src) | Arrow IPC. With rows its checks derived
/// (`also`), the header is (table, src, [(their table, their IPC's length)]) and their IPC comes before the rows'. What its
/// node worked the rows out by (`by`) is fields of src's object (`Sent`): never a fourth element.
fn encode(table: &str, src: &Src, batch: &RecordBatch, also: &[(String, RecordBatch)], by: &WorkedBy) -> Result<Vec<u8>> {
    let derived = also.iter().map(|(t, b)| Ok((t.clone(), crate::log::encode_ipc(std::slice::from_ref(b))?))).collect::<Result<Vec<_>>>()?;
    framed(table, src, &derived, by, &crate::log::encode_ipc(std::slice::from_ref(batch))?)
}

/// `encode`'s body around the IPC bytes.
fn framed(table: &str, src: &Src, also: &[(String, Vec<u8>)], by: &WorkedBy, rows: &[u8]) -> Result<Vec<u8>> {
    let lens = || also.iter().map(|(t, b)| (t, b.len())).collect::<Vec<_>>();
    // (`by` rides inside src: a leader from before reads the header as it always did, its `Src` skipping what it doesn't know)
    let sent = Sent { src, by: by.clone() };
    let head = match also.is_empty() {
        true => serde_json::to_vec(&(table, sent))?,
        false => serde_json::to_vec(&(table, sent, lens()))?,
    };
    let mut body = [&(head.len() as u32).to_le_bytes()[..], &head].concat();
    also.iter().for_each(|(_, b)| body.extend_from_slice(b));
    body.extend_from_slice(rows);
    Ok(body)
}

/// A checked append's source and what its rows were worked out by, as one object: the latter's fields are beside `Src`'s,
/// and an older leader's `Src` skips them (12-09 audit L11).
#[derive(Serialize, Deserialize)]
struct Sent<S> {
    #[serde(flatten)]
    src: S,
    #[serde(flatten)]
    by: WorkedBy,
}

/// The header of a checked append (`framed`): without derived rows or with them.
#[derive(Deserialize)]
#[serde(untagged)]
enum Head {
    Plain(String, Sent<Src>),
    Derived(String, Sent<Src>, Vec<(String, usize)>),
}

/// `encode`'s body, read back: a body cut short is an error (`tools/fuzz_doors.py` sends such).
pub fn decode(body: bytes::Bytes) -> Result<(String, Src, RecordBatch, Vec<(String, RecordBatch)>, WorkedBy)> {
    let cut = || anyhow::anyhow!("an append cut short");
    let n = u32::from_le_bytes(body.get(..4).ok_or_else(|| anyhow::anyhow!("an empty append"))?.try_into()?) as usize;
    let (table, sent, lens) = match serde_json::from_slice(body.get(4..4usize.saturating_add(n)).ok_or_else(cut)?)? {
        Head::Plain(t, s) => (t, s, vec![]),
        Head::Derived(t, s, l) => (t, s, l),
    };
    let (src, by) = (sent.src, sent.by);
    let (mut at, mut also) = (4 + n, vec![]);
    for (t, len) in lens {
        let ipc = body.get(at..at.checked_add(len).ok_or_else(cut)?).ok_or_else(cut)?;
        also.extend(crate::log::decode(ipc)?.into_iter().map(|b| (t.clone(), b)));
        at += len;
    }
    let mut rows = crate::log::decode(body.get(at..).ok_or_else(cut)?)?;
    // (a big batch comes in row slices, `log::encode_ipc`: all of them are the append)
    let batch = match rows.len() {
        0 => bail!("an append with no rows"),
        1 => rows.remove(0),
        _ => datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?,
    };
    Ok((table, src, batch, also, by))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};

    async fn fresh() -> Result<(std::path::PathBuf, Arc<Lake>)> {
        let dir = std::env::temp_dir().join(format!("pondra-shaped-key-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        Ok((dir, lake))
    }

    #[tokio::test]
    async fn a_key_shape_found_once_is_not_looked_for_again() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let meta = { let mut entry = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Utf8".into())]); entry.key = vec!["id".into()]; entry.ids = true; entry };
        let rows = |ids: Vec<i64>| -> Result<RecordBatch> {
            let n = ids.len();
            let v: ArrayRef = Arc::new(StringArray::from(vec!["x"; n]));
            Ok(RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(ids)) as ArrayRef), ("v", v)])?)
        };
        let two = rows(vec![1, 1])?;
        // (both keys taken away by the writer: nothing is looked up in the table)
        let gone = vec![Some(false), Some(false)];
        let err = key_check_over(&lake, "s.t", &meta, &two, &gone, false).await.err().expect("a key twice");
        assert_eq!(crate::codes::of(&err), "23505");
        assert!(crate::codes::words(&err).contains(r#""t_pkey": Key (id)=(1)"#), "{}", crate::codes::words(&err));
        key_check_over(&lake, "s.t", &meta, &two, &gone, true).await?;
        let kept = rows(vec![1])?;
        let err = key_check_over(&lake, "s.t", &meta, &kept, &[Some(true)], true).await.err().expect("a key the writer keeps");
        assert_eq!(crate::codes::of(&err), "23505");
        assert!(crate::codes::words(&err).contains(r#""t_pkey""#), "{}", crate::codes::words(&err));
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[test]
    fn a_unique_value_that_each_row_keeps_is_looked_for_in_no_other() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, StringViewArray};
        let rows = |of: &[(Option<i64>, Option<&str>)]| {
            let ids = Arc::new(Int64Array::from_iter(of.iter().map(|(id, _)| *id))) as ArrayRef;
            RecordBatch::try_from_iter_with_nullable([(crate::text::ROW_ID, ids, true), ("u", Arc::new(StringArray::from_iter(of.iter().map(|(_, u)| *u))) as ArrayRef, true)]).unwrap()
        };
        let old = rows(&[(Some(1), Some("a")), (Some(2), Some("b")), (Some(3), None)]);
        let u: Constraint = serde_json::from_value(serde_json::json!({"name": "u", "kind": "unique", "columns": ["u"], "enforced": true}))?;
        let t = TableMeta::default();
        for (new, kept) in [
            (vec![(Some(1), Some("a"))], true),
            (vec![(Some(3), None), (Some(2), Some("b"))], true),
            (vec![(Some(1), Some("b")), (Some(2), Some("a"))], false), // (they swap them)
            (vec![(Some(1), Some("a")), (Some(2), Some("c"))], false),
            (vec![(Some(1), Some("a")), (None, Some("a"))], false), // (a new row)
            (vec![(Some(4), Some("a"))], false),
        ] {
            assert_eq!(keeps(&t, &u, Some(&old), &rows(&new))?, kept, "{new:?}");
        }
        assert!(!keeps(&t, &u, None, &old)?, "a plain INSERT's or a loader's: nothing they replace");
        let read = RecordBatch::try_from_iter_with_nullable([
            (crate::text::ROW_ID, old.column(0).clone(), true),
            ("u", Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), None])) as ArrayRef, true),
        ])?;
        assert!(keeps(&t, &u, Some(&read), &old)?, "a scan's texts are the same texts");
        Ok(())
    }

    #[test]
    fn a_checked_append_sent_in_slices_reaches_the_leader_whole() -> Result<()> {
        // (audit 10-31 H2: a big batch goes in row slices, `log::encode_ipc`, and the leader took the first only)
        let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(0..1000)) as ArrayRef)])?;
        let src = Src { producer: "p".into(), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None };
        for k in [1, 3] {
            let body = framed("s.t", &src, &[], &WorkedBy::default(), &crate::log::encode_sliced(std::slice::from_ref(&batch), |_| k)?)?;
            let (table, back, rows, also, _) = decode(body.into())?;
            assert_eq!((table.as_str(), back.seq, &rows, also.len()), ("s.t", 1, &batch, 0), "{k} slices");
        }
        Ok(())
    }

    /// Step 9 Q1: the rows a checked append's checks derived reach the leader with it, each under its table, and the rows
    /// whole; a body cut inside them is refused.
    #[test]
    fn a_checked_appends_derived_rows_reach_the_leader_with_it() -> Result<()> {
        let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef)])?;
        let counts = RecordBatch::try_from_iter([("failed", Arc::new(Int64Array::from(vec![3])) as ArrayRef)])?;
        let rejects = RecordBatch::try_from_iter([("row", Arc::new(StringArray::from(vec!["{}", "{}"])) as ArrayRef)])?;
        let src = Src { producer: "p".into(), seq: 2, prev: None, door: false, for_table: None, by: None, keys: None };
        let also = vec![("pondra$expectations".to_string(), counts.clone()), ("pondra$rejects".to_string(), rejects.clone())];
        let body = encode("s.t", &src, &batch, &also, &WorkedBy::default())?;
        let (table, back, rows, got, _) = decode(body.clone().into())?;
        assert_eq!((table.as_str(), back.seq, &rows), ("s.t", 2, &batch));
        assert_eq!(got, also);
        let head = 4 + u32::from_le_bytes(body[..4].try_into()?) as usize;
        assert!(decode(body[..head + 8].to_vec().into()).is_err(), "cut inside the derived rows");
        Ok(())
    }

    /// 12-08 audit L5: the ids of the rules a checked append's rows were checked against, and the order of the columns they
    /// were put in by, reach the leader with them, with or without derived rows; a node from before sends none.
    #[test]
    fn a_checked_appends_rule_ids_reach_the_leader_with_it() -> Result<()> {
        let batch = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(0..3)) as ArrayRef)])?;
        let src = Src { producer: "p".into(), seq: 3, prev: None, door: false, for_table: None, by: None, keys: None };
        let ids = WorkedBy { rules: Some(vec!["e1".into(), "k1".into()]), placed: Some(7), parents: [("p".to_string(), 3)].into(), ..Default::default() };
        let empty = WorkedBy { rules: Some(vec![]), placed: None, ..Default::default() };
        let before = WorkedBy::default();
        let body = encode("s.t", &src, &batch, &[], &ids)?;
        let (table, back, rows, also, by) = decode(body.into())?;
        assert_eq!((table.as_str(), back.seq, &rows, also.len()), ("s.t", 3, &batch, 0));
        assert_eq!(by, ids);
        // (with derived rows, and no rule ids: the rows and their rows come back, the rules none)
        let counts = RecordBatch::try_from_iter([("failed", Arc::new(Int64Array::from(vec![3])) as ArrayRef)])?;
        let also = vec![("pondra$expectations".to_string(), counts.clone())];
        let (_, _, rows, got, by) = decode(encode("s.t", &src, &batch, &also, &empty)?.into())?;
        assert_eq!((&rows, got.len(), &by), (&batch, 1, &empty));
        assert_eq!(got, vec![("pondra$expectations".to_string(), counts.clone())]);
        let (_, _, _, got, by) = decode(encode("s.t", &src, &batch, &also, &before)?.into())?;
        assert_eq!((got.len(), &by), (1, &before));
        // (a leader from before 12-08 reads a header of 2 or 3 elements, never 4: the ids ride inside src, which its `Src` skips)
        let header = |body: &[u8]| -> Result<Vec<u8>> {
            let head = 4 + u32::from_le_bytes(body[..4].try_into()?) as usize;
            Ok(body[4..head].to_vec())
        };
        for (body, len) in [
            (encode("s.t", &src, &batch, &[], &ids)?, 2),
            (encode("s.t", &src, &batch, &also, &ids)?, 3),
            (encode("s.t", &src, &batch, &also, &empty)?, 3),
            (encode("s.t", &src, &batch, &[], &before)?, 2),
        ] {
            let value: serde_json::Value = serde_json::from_slice(&header(&body)?)?;
            assert_eq!(value.as_array().map(Vec::len), Some(len), "{value}");
        }
        // (an older leader's reading of a plain header: its `Src` is read, the rule ids beside it are not)
        let body = encode("s.t", &src, &batch, &[], &ids)?;
        let (table, old): (String, crate::log::Src) = serde_json::from_slice(&header(&body)?)?;
        assert_eq!((table.as_str(), old.seq), ("s.t", 3));
        assert_eq!(decode(body.into())?.4, ids);
        // (a node from before: no rule ids, a 2-element header)
        let body = encode("s.t", &src, &batch, &[], &before)?;
        let value: serde_json::Value = serde_json::from_slice(&header(&body)?)?;
        assert_eq!(value.as_array().map(Vec::len), Some(2));
        assert!(!String::from_utf8_lossy(&header(&body)?).contains("parents"), "a node from before writes no parents");
        assert_eq!(decode(body.into())?.4, before);
        Ok(())
    }

    /// The door that takes rows through SQL names the key it refuses, in its kind's words: a UNIQUE the leader checks, or a FOREIGN KEY.
    #[test]
    fn the_door_says_which_kind_of_key_it_refuses() {
        use crate::table_record::{Constraint, Kind, OnViolation};
        let mut m = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Int64".into())]);
        let mut k = Constraint { name: "u".into(), kind: Kind::Unique, columns: vec!["v".into()], references: None, enforced: true, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None };
        m.constraints = vec![k.clone()];
        assert_eq!(door(&m, "t").unwrap_err().to_string(), "t has UNIQUE (v): it takes rows through SQL's INSERT, UPDATE and MERGE, which check them on the leader");
        k = Constraint { name: "f".into(), kind: Kind::ForeignKey, references: Some(("p".into(), vec!["id".into()])), on: Some(OnViolation::Fail), ..k };
        m.constraints = vec![k];
        assert_eq!(door(&m, "t").unwrap_err().to_string(), "t has FOREIGN KEY (v): it takes rows through SQL's INSERT, UPDATE and MERGE, which check them on the leader");
    }

    /// `ALTER CONSTRAINT` is read here, as sqlparser takes none of it: each option once, INITIALLY DEFERRED is DEFERRABLE (so NOT
    /// DEFERRABLE with it is refused, as CREATE refuses it), and no option or one twice is 42601. Another ALTER TABLE is none.
    #[test]
    fn alter_constraint_is_read_with_its_options_or_refused() {
        use crate::table_record::Defer;
        let read = |sql: &str| match altered(sql) {
            Some(Stmt::Ddl(mut d)) => match d.pop() {
                Some(crate::ddl::Ddl::Constraint { table, change: Change::Alter { name, defer, enforced } }) => Ok((table, name, defer, enforced)),
                _ => panic!("{sql}: not an ALTER CONSTRAINT"),
            },
            Some(Stmt::Refused(code, _)) => Err(code),
            _ => panic!("{sql}: not read"),
        };
        assert_eq!(read("ALTER TABLE s.c ALTER CONSTRAINT k NOT ENFORCED").unwrap(), ("s.c".to_string(), "k".to_string(), None, Some(false)));
        assert_eq!(read("alter table only c alter constraint k enforced;").unwrap(), ("c".to_string(), "k".to_string(), None, Some(true)));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k DEFERRABLE").unwrap().2, Some(Defer::Immediate));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k INITIALLY DEFERRED").unwrap().2, Some(Defer::Deferred));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k NOT DEFERRABLE").unwrap().2, Some(Defer::Never));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k NOT DEFERRABLE INITIALLY IMMEDIATE NOT ENFORCED").unwrap().2, Some(Defer::Never));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k NOT DEFERRABLE INITIALLY DEFERRED"), Err("42601"));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k"), Err("42601"));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k ENFORCED ENFORCED"), Err("42601"));
        assert_eq!(read("ALTER TABLE c ALTER CONSTRAINT k DEFERRABLE NOT DEFERRABLE"), Err("42601"));
        assert!(altered("ALTER TABLE c ADD CONSTRAINT k UNIQUE (v)").is_none(), "another ALTER TABLE is none");
    }

    /// A table from before a CREATE refused a name given twice: RENAME CONSTRAINT gives one of the two the new name, the key
    /// before another, so each has its own after it (both took it before, and stayed one name).
    #[tokio::test]
    async fn two_constraints_of_one_name_are_told_apart_by_a_rename() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let mut m = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Int64".into())]);
        m.key = vec!["id".into()];
        m.checks = vec![("t_pkey".into(), "id > 0".into()), ("x".into(), "v > 0".into())];
        m.constraints = vec![Constraint { name: "x".into(), kind: Kind::Unique, columns: vec!["v".into()], references: None, enforced: true, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None }];
        let key = crate::store::table_key("t");
        lake.cat.commit(vec![(key.clone(), crate::store::json(&m))], &[]).await?;
        for (name, to) in [("t_pkey", "k"), ("x", "u")] {
            apply(&lake, "t", Change::Rename { name: name.into(), to: to.into() }).await?;
        }
        let m: TableMeta = lake.cat.get(&key).await?.expect("the table is there");
        assert_eq!((m.key_called("t").as_str(), m.constraints[0].name.as_str()), ("k", "u"));
        assert_eq!(m.checks.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["t_pkey", "x"]);
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// Step 9 T4-2a: a FOREIGN KEY said NOT ENFORCED is a link on the leader: its parent found (the parent's PRIMARY KEY
    /// where no columns are named), its id given where it has none and kept where it has one, each refusal with Postgres's
    /// code, and a fact left as it is.
    #[tokio::test]
    async fn a_link_finds_its_parent_or_is_refused_with_postgres_codes() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let columns = |c: &[(&str, &str)]| c.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect::<Vec<_>>();
        let put = |name: &'static str, meta: TableMeta| (crate::store::table_key(name), crate::store::json(&meta));
        let mut customers = TableMeta::with_columns(columns(&[("id", "Int64"), ("name", "Utf8")]));
        customers.key = vec!["id".into()];
        let mut shops = TableMeta::with_columns(columns(&[("id", "Int64")]));
        shops.constraints = vec![Constraint { name: "shops_pkey".into(), kind: Kind::PrimaryKey, columns: vec!["id".into()], references: None, enforced: false, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None }];
        let plain = TableMeta::with_columns(columns(&[("code", "Utf8")]));
        lake.cat.commit(vec![put("customers", customers), put("shops", shops), put("plain", plain)], &[]).await?;
        let child = TableMeta::with_columns(columns(&[("x", "Int64"), ("t", "Utf8")]));
        let link = |to: &str, cols: &[&str], keys: &[&str]| Constraint {
            name: "c_fkey".into(),
            kind: Kind::ForeignKey,
            columns: cols.iter().map(|c| c.to_string()).collect(),
            references: Some((to.into(), keys.iter().map(|k| k.to_string()).collect())),
            enforced: false,
            on: Some(crate::rules::OnViolation::Keep),
            full: false,
            index: false,
            id: String::new(),
            held: Default::default(),
            over: None,
        };
        // (the parent's key taken where none is named, and an id given)
        let mut c = link("customers", &["x"], &[]);
        link_to(&lake, "s.orders", &child, &mut c).await?;
        assert_eq!(c.references, Some(("customers".to_string(), vec!["id".to_string()])));
        assert!(!c.id.is_empty());
        // (an id given is kept)
        let mut kept = link("shops", &["x"], &["id"]);
        kept.id = "given".into();
        link_to(&lake, "s.orders", &child, &mut kept).await?;
        assert_eq!(kept.id, "given");
        // (a self-reference: the child's own entry is the parent)
        let mut own = TableMeta::with_columns(columns(&[("id", "Int64"), ("boss", "Int64")]));
        own.key = vec!["id".into()];
        let mut boss = link("emp", &["boss"], &[]);
        link_to(&lake, "emp", &own, &mut boss).await?;
        assert_eq!(boss.references, Some(("emp".to_string(), vec!["id".to_string()])));
        // (each refusal, with its SQLSTATE)
        let cases = [
            (link("nowhere", &["x"], &[]), "42P01"),
            (link("plain", &["x"], &[]), "42704"),
            (link("customers", &["x"], &["nope"]), "42703"),
            (link("plain", &["x"], &["code"]), "42830"),
            (link("customers", &["x", "t"], &["id"]), "42830"),
            (link("customers", &["t"], &[]), "42804"),
        ];
        for (mut c, code) in cases {
            let err = link_to(&lake, "s.orders", &child, &mut c).await.err().unwrap_or_else(|| panic!("{code} refused"));
            assert_eq!(crate::codes::of(&err), code, "{}", crate::codes::words(&err));
        }
        // (a key written twice in the referenced columns is 42830 said or not: `(x, x)` was taken for UNIQUE (x, y))
        for enforced in [false, true] {
            let mut dup = Constraint { enforced, ..link("customers", &["x", "x"], &["id", "id"]) };
            let err = link_to(&lake, "s.orders", &child, &mut dup).await.err().expect("a key named twice");
            assert_eq!(crate::codes::of(&err), "42830", "{}", crate::codes::words(&err));
        }
        // (an enforced key needs a parent whose PRIMARY KEY Pondra keeps, and refuses a parent with a TTL or a merge column on
        // its key: its rows would change under the child without asking who names them)
        let parent_with = |enforced: bool| {
            let mut m = TableMeta::with_columns(columns(&[("id", "Int64")]));
            m.key = vec!["id".into()];
            m.constraints = vec![Constraint { name: "pkey".into(), kind: Kind::PrimaryKey, columns: vec!["id".into()], references: None, enforced, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None }];
            m
        };
        let mut timed = parent_with(true);
        timed.ttl = Some(("id".into(), 3600));
        let mut merged = parent_with(true);
        merged.merge.insert("id".into(), "max".into());
        lake.cat.commit(vec![put("keyed", parent_with(true)), put("timed", timed), put("merged", merged)], &[]).await?;
        let strict = |to: &str, cols: &[&str], keys: &[&str]| Constraint { enforced: true, ..link(to, cols, keys) };
        for (mut c, code) in [
            (strict("shops", &["x"], &[]), "42704"),
            (strict("shops", &["x"], &["id"]), "42830"),
            (strict("timed", &["x"], &[]), "0A000"),
            (strict("merged", &["x"], &[]), "0A000"),
        ] {
            let err = link_to(&lake, "s.orders", &child, &mut c).await.err().unwrap_or_else(|| panic!("{code} refused"));
            assert_eq!(crate::codes::of(&err), code, "{}", crate::codes::words(&err));
        }
        let mut kept = strict("keyed", &["x"], &[]);
        link_to(&lake, "s.orders", &child, &mut kept).await?;
        assert!(matches!(kept.on, Some(crate::rules::OnViolation::Fail)) && !kept.held.unproven, "an enforced key is kept as Fail");
        // (a fact, said NOT ENFORCED with no ON VIOLATION kept as one: it is left as it is)
        let mut fact = Constraint { on: None, ..link("nowhere", &["x"], &[]) };
        link_to(&lake, "s.orders", &child, &mut fact).await?;
        assert_eq!((fact.references, fact.id.is_empty()), (Some(("nowhere".to_string(), vec![])), true));
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A FOREIGN KEY kept as a link reads every key its parent holds, so its maker reads all of the parent (12-08 audit M1,
    /// Postgres's REFERENCES): refused 42501 to a scope that doesn't; a whole scope, a self-reference and a fact ask nothing.
    #[tokio::test]
    async fn a_link_asks_its_maker_to_read_all_of_its_parent() -> Result<()> {
        let (dir, lake) = fresh().await?;
        let link = |to: &str, on: Option<crate::rules::OnViolation>| Constraint {
            name: "c_fkey".into(),
            kind: Kind::ForeignKey,
            columns: vec!["x".into()],
            references: Some((to.into(), vec![])),
            enforced: false,
            on,
            full: false,
            index: false,
            over: Default::default(),
            id: String::new(),
            held: Default::default(),
        };
        let (keep, none) = (Some(crate::rules::OnViolation::Keep), crate::rights::Scope::nothing());
        let err = may_reference(&lake, "orders", &link("customers", keep), &none).await.expect_err("a scope that doesn't read the parent");
        assert_eq!(crate::codes::of(&err), "42501", "{}", crate::codes::words(&err));
        may_reference(&lake, "orders", &link("customers", keep), &crate::rights::Scope::everything()).await?;
        may_reference(&lake, "emp", &link("emp", keep), &none).await?; // (its own table)
        may_reference(&lake, "orders", &link("customers", None), &none).await?; // (a fact: never read)
        // (where statements come in: CREATE OR ALTER TABLE's links are asked as CREATE TABLE's are)
        let sql = "CREATE TABLE orders (x BIGINT, CONSTRAINT c_fkey FOREIGN KEY (x) REFERENCES customers (id) NOT ENFORCED ON VIOLATION FAIL)";
        let or_alter = crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Object(crate::objects::Op::OrAlterTable { name: "orders".into(), sql: sql.into() })]);
        let made = crate::write::parse(sql).expect("a statement");
        assert!(matches!(made, crate::write::Stmt::Create(_)), "a CREATE TABLE");
        for stmt in [made, or_alter] {
            let err = may_reference_in(&lake, &stmt, &none).await.expect_err("a scope that doesn't read the parent");
            assert_eq!(crate::codes::of(&err), "42501", "{}", crate::codes::words(&err));
            may_reference_in(&lake, &stmt, &crate::rights::Scope::everything()).await?;
        }
        // (12-09 audit M10: CREATE TABLE … CLONE copies the source's links, so the clone's maker reads the parent too)
        let put = |name: &'static str, meta: TableMeta| (crate::store::table_key(name), crate::store::json(&meta));
        let mut customers = TableMeta::with_columns(vec![("id".into(), "Int64".into())]);
        customers.key = vec!["id".into()];
        let mut orders = TableMeta::with_columns(vec![("x".into(), "Int64".into())]);
        orders.constraints = vec![link("customers", keep)];
        lake.cat.commit(vec![put("customers", customers), put("orders", orders)], &[]).await?;
        // (and wrapped: IF NOT EXISTS as it parses, 12-10 audit M3, and any wrapper, OR REPLACE's included, however deep)
        let bare = crate::ddl::Ddl::Clone { name: "orders2".into(), from: "orders".into() };
        let quiet = crate::write::parse("CREATE TABLE IF NOT EXISTS orders2 CLONE orders").expect("a statement");
        assert!(matches!(&quiet, crate::write::Stmt::Ddl(ds) if matches!(ds.as_slice(), [crate::ddl::Ddl::Unless { .. }])), "IF NOT EXISTS wraps it");
        let replacing = crate::ddl::Ddl::Replacing { name: "orders2".into(), then: Box::new(bare.clone()) };
        let nested = crate::ddl::Ddl::Unless { name: "orders2".into(), kind: "relation".into(), then: Box::new(replacing.clone()) };
        for clone in [crate::write::Stmt::Ddl(vec![bare]), quiet, crate::write::Stmt::Ddl(vec![replacing]), crate::write::Stmt::Ddl(vec![nested])] {
            let err = may_reference_in(&lake, &clone, &none).await.expect_err("a clone's maker that doesn't read the parent");
            assert_eq!(crate::codes::of(&err), "42501", "{}", crate::codes::words(&err));
            may_reference_in(&lake, &clone, &crate::rights::Scope::everything()).await?;
        }
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
