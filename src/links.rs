//! The parent's side of an enforced FOREIGN KEY, and what makes, takes off or can't stand beside such a key: a row or a key that
//! leaves a table looks for the rows that still name it, in
//! every table with a key to it, and is refused while one does (23503, Postgres's words). The child's side is `rules::links`.
//!
//! A look is of a moment: what a child took since is for the sequencer to see (`Flush::children`, `Ack::behind`), as what a
//! parent let go since a child looked is (`Flush::lets_go`, `Part::parents`). So of a child's row and the delete of its
//! parent, whichever is ordered second is sent back and looks again (invariant 537).
//!
//! A parent's own DELETE by key costs one read of the child's key column narrowed to the key, and a COMMIT in place of one append:
//! still one commit in the bucket. Clustered or keyed by that column, the child is read by the files that may hold the key, else
//! that column of every file: Postgres's "index the referencing column". A child's INSERT costs nothing new.
//!
//! An action of a key (ON DELETE CASCADE, SET NULL, SET DEFAULT, ON UPDATE …) changes each child that names the rows, a level at a
//! time (`follow`): one read of the child, narrowed to the keys where it can be, and the changed rows wait in memory until COMMIT, to a
//! quarter of the node's query memory. A table no key names costs one read of its entry, in memory, and no transaction.
use crate::codes::coded;
use crate::ddl::Ddl;
use crate::rules::{keys, Expected, Link, Table};
use crate::store::json;
use crate::table_record::{Action, Constraint, Held};
use crate::store::{table_key, DataFile, Lake, TableMeta};
use crate::text::quoted;
use crate::write::Stmt;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{Array, AsArray, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::prelude::{ident, SessionContext};
use futures::StreamExt;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// The rows one write takes away from each table and those it puts there (old, new), as the tables keep them (`as_kept`).
pub(crate) type Own = BTreeMap<String, (Vec<RecordBatch>, Vec<RecordBatch>)>;

/// An enforced key a transaction made, as its COMMIT keeps it. `child` and `link`'s parent are the lake's names now (a hidden one for a
/// table made here); `to` and `parent` are their names once it is in, `then` both entries as it writes them, child first (`keyed`).
pub(crate) struct Made { pub child: String, pub to: String, pub parent: String, pub at: Option<usize>, pub link: Constraint, pub then: Option<(Arc<TableMeta>, Arc<TableMeta>)> } // (at: its place in a hidden table's entry, which hasn't got it)

/// The entries a COMMIT is about to write: its renames' puts, the tables it makes, and those it alters. One COMMIT writes each table
/// once, so a key's two entries are found here, wherever the commit put them.
pub(crate) struct Entries<'a> { pub moved: &'a mut Vec<(String, Vec<u8>)>, pub defined: &'a mut Vec<(String, Arc<TableMeta>)>, pub altered: &'a mut Vec<(String, Arc<TableMeta>)> }

/// An enforced key that names a parent: its child, and what a look for the parent's values there needs.
#[derive(Clone)]
pub(crate) struct Kept {
    child: String,
    meta: Arc<TableMeta>,
    table: Arc<Table>,
    link: Link,
    near: bool, // (its columns compare as its parent's do, so the look may name the values: `change::narrowed`)
}

/// The keys a write takes away from tables that enforced keys name, and its own rows of the tables on either side.
pub(crate) struct LetGo {
    keys: Vec<(String, Kept, RecordBatch, bool)>, // (the parent, the key, the values no row of the parent has after the write, whether an action of the key goes with them)
    pub own: Own,
    /// The parents whose actions have run (a COMMIT's): a row found came since.
    pub ran: BTreeSet<String>,
}

/// Does the table have an enforced key of its own to another? Its rows are then kept for the look of a COMMIT.
pub(crate) fn holds(m: &TableMeta) -> bool { m.links().any(|c| c.enforced) }

/// What a COMMIT in flight that takes keys from `parent` writes in `lake_lock::Flown` beside its tables: a name no table has,
/// so a COMMIT with rows that name the parent waits for it, and no other does.
pub(crate) fn going(parent: &str) -> String { format!("{parent}\u{1}") }

/// Does `stmt`, autocommitted, take a key away from the keyed table `stored`, which an enforced key names? Then it runs as a
/// transaction of its own, whose COMMIT looks for the rows that name it.
pub(crate) fn takes(stored: &TableMeta, stmt: &Stmt) -> bool {
    let deletes = match stmt {
        Stmt::Delete(..) => true,
        Stmt::Merge(m) => m.deletes(),
        _ => false,
    };
    stored.kept_for.is_some() && (deletes || crate::txn::sets_key(&stored.logical_ref(), stmt))
}

/// Table `name`'s entry as this statement reads it: its transaction's own, else the lake's.
pub(crate) async fn entry(lake: &Lake, name: &str) -> Result<Option<Arc<TableMeta>>> {
    match crate::txn::own_in(lake, name) {
        Some(own) => Ok(own),
        None => lake.cat.meta(&table_key(name)).await,
    }
}

/// The enforced keys that name `parent` (its entry `p`): each table's the catalog's records say, and its own to itself, which
/// have no record. (The parent's own is last, so a key to itself is looked for after the rest.)
async fn children(lake: &Lake, parent: &str, p: &Arc<TableMeta>) -> Result<Vec<Kept>> {
    let (of, mut out) = (p.rules()?, vec![]);
    // (the tables this transaction keeps a key to are children too: their key isn't in the catalog's records before COMMIT)
    let mut names = crate::ddl::linked(lake, parent).await?;
    names.extend(crate::txn::links_to(parent).into_iter().map(|(t, _)| t));
    names.retain(|n| n != parent);
    names.sort();
    names.dedup();
    names.push(parent.to_string());
    for child in names {
        let Some(meta) = (if child == parent { Some(p.clone()) } else { entry(lake, &child).await? }) else { continue }; // (dropped since)
        let table = meta.rules()?;
        for link in table.links.iter().filter(|l| l.enforced && l.parent == parent) {
            out.push(Kept { child: child.clone(), meta: meta.clone(), near: alike(&table, &of, link), table: table.clone(), link: link.clone() });
        }
    }
    Ok(out)
}

/// Is each column of `l` of its parent column's own type, or both plain integers, or both plain text? Then a value of the parent
/// is written in a condition on the child as it is (a DOUBLE's or a DECIMAL's is not: `=` compares those by another type).
fn alike(child: &Table, parent: &Table, l: &Link) -> bool {
    let of = |t: &Table, c: &str| Some((t.schema.field_with_name(c).ok()?.data_type().clone(), t.column(c)?.held.clone()));
    let text = |t: &DataType, held: &Option<String>| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) && held.as_deref().is_none_or(|h| crate::column_types::named(h).is_none());
    l.columns.iter().zip(&l.keys).all(|(c, k)| match (of(child, c.as_str()), of(parent, k.as_str())) {
        (Some(a), Some(b)) => a == b || (a.0.is_integer() && b.0.is_integer()) || (text(&a.0, &a.1) && text(&b.0, &b.1)),
        _ => false,
    })
}

/// `b`'s rows but those marked `_deleted`.
fn live(b: &RecordBatch) -> Result<RecordBatch> {
    let Some(gone) = b.column_by_name("_deleted").and_then(|d| d.as_boolean_opt()) else { return Ok(b.clone()) };
    Ok(filter_record_batch(b, &BooleanArray::from((0..b.num_rows()).map(|i| !(gone.is_valid(i) && gone.value(i))).collect::<Vec<bool>>()))?)
}

/// The columns `on` (by SQL's names; `_row_id` too) of the live rows of `rows`, table `t`'s, as one batch, marked as the table
/// holds them. A column a batch hasn't is an error, never a NULL, which would name nothing.
fn columns_of(t: &Table, on: &[String], rows: &[RecordBatch]) -> Result<RecordBatch> {
    let mut fields = vec![];
    for c in on {
        fields.push(match t.typed.field_with_name(c) {
            Ok(f) => f.clone().with_nullable(true),
            Err(_) if c == crate::text::ROW_ID => Field::new(c, DataType::Int64, true),
            Err(_) => bail!("no column {c}"),
        });
    }
    let (schema, mut out): (SchemaRef, _) = (Arc::new(Schema::new(fields)), vec![]);
    for b in rows.iter().filter(|b| b.num_rows() > 0) {
        if let Some(c) = on.iter().find(|c| b.column_by_name(c.as_str()).is_none()) {
            bail!("no column {c}");
        }
        out.push(crate::rules::fit::conform(&live(b)?, &schema)?);
    }
    Ok(concat_batches(&schema, &out)?)
}

/// `b`'s rows with no NULL in them, each once: the keys they are, or name (MATCH SIMPLE: a key with a NULL names nothing).
fn tuples(b: RecordBatch) -> Result<RecordBatch> {
    let whole = BooleanArray::from((0..b.num_rows()).map(|i| b.columns().iter().all(|c| c.is_valid(i))).collect::<Vec<bool>>());
    let b = filter_record_batch(&b, &whole)?;
    let (columns, _) = crate::rules::links::distinct(b.columns().to_vec(), b.num_rows())?;
    Ok(RecordBatch::try_new(b.schema(), columns)?)
}

/// The values of `on` that rows `old` of table `t` had and none of `new` has. None: none.
fn let_go(t: &Table, on: &[String], old: &[RecordBatch], new: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    let had = tuples(columns_of(t, on, old)?)?;
    let gone = filter_record_batch(&had, &keys::absent(&had, &columns_of(t, on, new)?, on)?)?;
    Ok((gone.num_rows() > 0).then_some(gone))
}

/// A change's rows (`old` taken away or replaced, `new` put in) as table `meta` keeps them: of a keyed table's new rows each key's
/// last (or by its SEQUENCE BY the greatest), and the old ones but those the table keeps over a new one that came late.
pub(crate) fn as_kept(meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let some = |b: &[RecordBatch]| b.iter().filter(|b| b.num_rows() > 0).cloned().collect::<Vec<_>>();
    let (old, new) = (some(old), some(new));
    if meta.key.is_empty() {
        return Ok((old, new));
    }
    let Some(given) = crate::rules::concat_conformed(&new)? else { return Ok((old, new)) };
    let (kept, back) = crate::change::kept_and_replaced(meta, &given, crate::rules::concat_conformed(&old)?.as_ref())?;
    Ok((back.into_iter().collect(), vec![kept]))
}

/// A change's old rows, told apart by `_row_id`, which a new version keeps: those whose row stays, and those gone.
fn parted(old: &[RecordBatch], new: &[RecordBatch]) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let ids = |b: &RecordBatch| b.column_by_name(crate::text::ROW_ID).and_then(|c| c.as_primitive_opt::<Int64Type>().cloned());
    let kept: HashSet<i64> = new.iter().filter_map(&ids).flat_map(|c| c.iter().flatten().collect::<Vec<_>>()).collect();
    let (mut stay, mut gone) = (vec![], vec![]);
    for b in old.iter().filter(|b| b.num_rows() > 0) {
        let mask = match ids(b) {
            Some(c) => BooleanArray::from(c.iter().map(|i| i.is_some_and(|i| kept.contains(&i))).collect::<Vec<bool>>()),
            None => BooleanArray::from(vec![false; b.num_rows()]),
        };
        stay.push(filter_record_batch(b, &mask)?);
        gone.push(filter_record_batch(b, &datafusion::arrow::compute::not(&mask)?)?);
    }
    let some = |v: Vec<RecordBatch>| v.into_iter().filter(|b| b.num_rows() > 0).collect::<Vec<_>>();
    Ok((some(stay), some(gone)))
}

/// What an action joins the child to: `had`'s columns as `f0`, `f1`, … (the values rows had), then `has`'s as `t0`, … (those they have
/// now), each marked as it was, as `=` compares by the mark.
fn as_joined(had: &RecordBatch, has: Option<&RecordBatch>) -> Result<RecordBatch> {
    let (mut fields, mut columns) = (vec![], vec![]);
    for (p, b) in [("f", Some(had)), ("t", has)].into_iter().filter_map(|(p, b)| Some((p, b?))) {
        for (i, f) in b.schema().fields().iter().enumerate() {
            fields.push(f.as_ref().clone().with_name(format!("{p}{i}")));
            columns.push(b.column(i).clone());
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// The keys `on` of the rows `gone`, as `as_joined` names them. None: none.
fn went(t: &Table, on: &[String], gone: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    let had = tuples(columns_of(t, on, gone)?)?;
    (had.num_rows() > 0).then(|| as_joined(&had, None)).transpose()
}

/// The batches of `rows` that give each row's `_row_id`.
fn with_ids(rows: &[RecordBatch]) -> Vec<RecordBatch> { rows.iter().filter(|b| b.column_by_name(crate::text::ROW_ID).is_some()).cloned().collect() }

/// Of the rows that stay (`stay`, their new versions in `new`), those whose key `on` changed: the value each had, and the one it has
/// (`as_joined`). All of them at once, so a statement that swaps two keys moves each one's rows with it.
fn moved(t: &Table, on: &[String], stay: &[RecordBatch], new: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    let named = [on, &[crate::text::ROW_ID.to_string()]].concat();
    let versions = with_ids(new); // (a MERGE's inserted rows have none)
    let (was, is, n) = (columns_of(t, &named, stay)?, columns_of(t, &named, &versions)?, on.len());
    let row = RowConverter::new(was.schema().fields()[..n].iter().map(|f| SortField::new(f.data_type().clone())).collect())?;
    let (a, b) = (row.convert_columns(&was.columns()[..n])?, row.convert_columns(&is.columns()[..n])?);
    let ids = |b: &RecordBatch| b.column(n).as_primitive::<Int64Type>().clone();
    let at: HashMap<i64, usize> = ids(&is).iter().enumerate().filter_map(|(i, id)| Some((id?, i))).collect();
    let (mut from, mut to) = (vec![], vec![]);
    for (i, id) in ids(&was).iter().enumerate() {
        let Some(&j) = id.and_then(|id| at.get(&id)) else { continue };
        if was.columns()[..n].iter().all(|c| c.is_valid(i)) && a.row(i) != b.row(j) {
            from.push(i as u32);
            to.push(j as u32);
        }
    }
    if from.is_empty() {
        return Ok(None);
    }
    let pick = |b: &RecordBatch, at: Vec<u32>| -> Result<RecordBatch> { Ok(take_record_batch(&b.project(&(0..n).collect::<Vec<_>>())?, &UInt32Array::from(at))?) };
    as_joined(&pick(&was, from)?, Some(&pick(&is, to)?)).map(Some)
}

/// The first row `sql` finds, as a DETAIL shows a key.
async fn first(ctx: &SessionContext, sql: &str) -> Result<Option<String>> {
    let found = crate::engine::sql(ctx, sql).await?.collect().await?;
    Ok(found.iter().find(|b| b.num_rows() > 0).map(|b| keys::shown(b.columns(), 0)))
}

/// What tells a key from every other: its child's name and its id, as a clone keeps its source's ids. A COMMIT that takes a key off
/// marks it, so the look for it (`again`) doesn't refuse rows for a key that is going.
pub(crate) fn mark(child: &str, id: &str) -> String { format!("{child}:{id}") }

/// A key's `mark` once its child `name` is called `to`.
pub(crate) fn marked_as(key: String, name: &str, to: &str) -> String {
    match key.rsplit_once(':') {
        Some((child, id)) if child == name => mark(to, id),
        _ => key,
    }
}

/// The child's rows (as `meta` keeps them, `table` its rules) that a write takes away or replaces, by what tells them: an append
/// table's `_row_id`, a keyed one's key. (A new row of a table with a SEQUENCE BY may lose to the one there: that one counts still.)
fn taken(meta: &TableMeta, table: &Table, old: &[RecordBatch], new: &[RecordBatch]) -> Result<RecordBatch> {
    let append = meta.key.is_empty();
    let key = if append { vec![crate::text::ROW_ID.to_string()] } else { meta.sql_key() };
    let rows = match append || meta.order.is_some() {
        true => old.to_vec(),
        false => [old, new].concat(),
    };
    columns_of(table, &key, &rows)
}

impl Kept {
    /// What tells this key from every other (`mark`).
    fn mark(&self) -> String { mark(&self.child, &self.link.rule.id) }

    /// Its child's rows `t` that name a value `n` (the parent's names), as `=` compares them; and those values.
    fn same(&self) -> String { self.link.columns.iter().zip(&self.link.keys).map(|(c, k)| format!("t.{} = n.{}", quoted(c), quoted(k))).collect::<Vec<_>>().join(" AND ") }
    fn shows(&self) -> String { self.link.keys.iter().map(|k| format!("n.{}", quoted(k))).collect::<Vec<_>>().join(", ") }

    /// A value of `keys` that one of `rows`, the child's, names.
    async fn named_by(&self, lake: &Lake, keys: &RecordBatch, rows: &[RecordBatch]) -> Result<Option<String>> {
        let mine = columns_of(&self.table, &self.link.columns, rows)?;
        if mine.num_rows() == 0 {
            return Ok(None);
        }
        let ctx = lake.session();
        ctx.register_batch("__pondra_mine", mine)?;
        ctx.register_batch("__pondra_keys", keys.clone())?;
        first(&ctx, &format!("SELECT {} FROM __pondra_mine AS t JOIN __pondra_keys AS n ON {} LIMIT 1", self.shows(), self.same())).await
    }

    /// A value of `keys` that a row of the child as of commit `at` names, but for the rows the same write takes away (`own`). Every
    /// row, granted or not (`every_row`); few keys are named in the read itself (`narrowed`), so a child clustered or keyed by the
    /// column is read where they may be, not whole.
    async fn referred(&self, lake: &Lake, keys: &RecordBatch, own: &Own, at: u64) -> Result<Option<String>> {
        let near = match self.near {
            true => crate::change::narrowed(&crate::rules::links::named(&self.link.columns, keys.columns().to_vec())?, &self.link.columns, "t"),
            false => None,
        };
        let near = near.map(|n| format!(" AND {n}")).unwrap_or_default();
        let taken = match own.get(&self.child) {
            Some((old, new)) => Some(taken(&self.meta, &self.table, old, new)?).filter(|b| b.num_rows() > 0),
            None => None,
        };
        let less = taken.as_ref().map(|b| format!(" LEFT ANTI JOIN __pondra_own AS o ON {}", b.schema().fields().iter().map(|f| format!("o.{0} = t.{0}", quoted(f.name()))).collect::<Vec<_>>().join(" AND "))).unwrap_or_default();
        let sql = format!("SELECT {} FROM {} AS t JOIN __pondra_keys AS n ON {}{near}{less} LIMIT 1", self.shows(), crate::write::sql_name(&self.child), self.same());
        let ctx = crate::constraints::every_row(lake, &sql, at).await?;
        ctx.register_batch("__pondra_keys", keys.clone())?;
        if let Some(b) = taken {
            ctx.register_batch("__pondra_own", b)?;
        }
        first(&ctx, &sql).await
    }

    /// May a row of the child that came after commit `from`, to `at`, name one of `keys`, none of its rows as of `from` doing so? The
    /// log says, which holds rows for a minute after they went into files; a bulk write's files, or a log that no longer reaches back
    /// to `from`, may. (The log first, then whether it reaches: `log_since`.)
    async fn doubted(&self, lake: &Lake, keys: &RecordBatch, from: u64, at: u64) -> Result<bool> {
        let Some(since) = crate::query::tail_unfiled(lake, &self.child, from, at).await? else { return Ok(true) };
        Ok(!crate::txn::log_since(lake, &self.child, from).await? || self.named_by(lake, keys, &since).await?.is_some())
    }

    /// What a refusal about this key is about: its child, named to whoever knows it (`Scope::told` hides it from the rest).
    fn about(&self, parent: &str) -> crate::codes::About {
        crate::codes::About { parent: Some(parent.into()), ..crate::codes::About::constraint(&self.child, &self.link.rule.name) }
    }

    /// The 23503 a parent's row gives while a row of the child names its key `shown`: Postgres's words, about the child.
    fn still_referenced(&self, parent: &str, shown: &str) -> anyhow::Error {
        let (p, c) = (crate::text::split(parent).1, crate::text::split(&self.child).1);
        let e = crate::codes::Violation(format!("update or delete on table \"{p}\" violates foreign key constraint \"{0}\" on table \"{c}\": Key ({1})=({shown}) is still referenced from table \"{c}\"", self.link.rule.name, self.link.keys.join(", ")), "23503");
        self.about(parent).on(e.into())
    }

    /// A row names a key that an action goes with: one that came since the action ran (`ran`: run again, it takes that row too), or in a
    /// write that runs none: it is refused by name, never let in without it.
    fn unrun(&self, parent: &str, ran: bool) -> anyhow::Error {
        let (p, c) = (crate::text::split(parent).1, crate::text::split(&self.child).1);
        self.about(parent).on(match ran {
            true => coded("40001", format!("could not serialize access: rows of {c} that name a row of {p} came as {} ran. Run it again", crate::ddl::link_label(&self.link.rule.name, &self.child))),
            false => coded("0A000", format!("{}{} isn't run for this write of {p}, which came from another database, through the bucket's inbox or by a load: run an UPDATE or DELETE on a node of {p}'s own database", crate::ddl::link_label(&self.link.rule.name, &self.child), self.link.held.words())),
        })
    }

    /// Refused (23503) while a row of the child, as this transaction has it, names one of `keys`.
    async fn unnamed(&self, lake: &Lake, parent: &str, keys: &RecordBatch, at: u64) -> Result<()> {
        match self.referred(lake, keys, &Own::new(), at).await? {
            Some(shown) => Err(self.still_referenced(parent, &shown)),
            None => Ok(()),
        }
    }

    /// Runs this key's `action` for the rows of its child that name one of `keys` (`as_joined`: with their new values, an UPDATE's), as
    /// the DELETE or UPDATE of the child it is. None: no row names one. (Few keys are named in the read itself, as in `referred`.)
    async fn act(&self, app: &crate::app::App, parent: &str, action: Action, keys: &RecordBatch, room: &mut usize, by: &crate::auth::Principal) -> Result<Option<(Arc<TableMeta>, Vec<RecordBatch>, Vec<RecordBatch>, bool)>> {
        let (cols, n) = (&self.link.columns, self.link.columns.len());
        let near = match self.near {
            true => crate::change::narrowed(&crate::rules::links::named(cols, keys.columns()[..n].to_vec())?, cols, "t"),
            false => None,
        };
        let on: Vec<String> = cols.iter().enumerate().map(|(i, c)| format!("t.{} = n.f{i}", quoted(c))).chain(near).collect();
        let set = |to: &dyn Fn(usize) -> String| Stmt::Update(self.child.clone(), cols.iter().enumerate().map(|(i, c)| (c.clone(), to(i))).collect(), None);
        let stmt = match action {
            Action::Cascade if keys.num_columns() == n => Stmt::Delete(self.child.clone(), None),
            Action::Cascade => set(&|i| format!("n.t{i}")),
            Action::SetNull => set(&|_| "NULL".into()),
            Action::SetDefault => set(&|_| "DEFAULT".into()),
            Action::NoAction | Action::Restrict => return Ok(None),
        };
        let done = crate::txn::acted(app, &self.child, &stmt, &on.join(" AND "), keys, room, by).await;
        done.map_err(|e| match e.is::<crate::change::Full>() {
            true => self.about(parent).on(coded("53200", format!("what a change of {parent} changes in the tables that name it waits in memory until it commits, and passed {} MB at {}, a quarter of the node's memory for queries: change fewer of its rows at a time, or {}", (crate::store::memory_limit() / 4) >> 20, self.child, crate::env::raise_memory()))),
            false => e,
        })
    }
}

impl LetGo {
    /// What `own` takes away from the tables that enforced keys name. `gone`: the tables the same write drops, whose keys go with them.
    /// `off`: the marks (`mark`) of the keys the same COMMIT takes off, which name nothing once it is in, so they're left out too.
    /// A parent a transaction keeps a key to is looked at even with no key in its entry yet (`txn::names`).
    pub(crate) async fn of(lake: &Lake, own: Own, gone: &[String], off: &BTreeSet<String>) -> Result<LetGo> {
        let mut keys = vec![];
        for (name, (old, new)) in own.iter().filter(|(_, (old, _))| !old.is_empty()) {
            let Some(p) = entry(lake, name).await?.filter(|p| p.kept_for.is_some() || crate::txn::names(name)) else { continue };
            let t = p.rules()?;
            let (stay, away) = parted(old, new)?; // (the rows that stay, and those gone: an action of a key goes with each kind of change)
            for k in children(lake, name, &p).await?.into_iter().filter(|k| !gone.contains(&k.child) && !off.contains(&mark(&k.child, &k.link.rule.id))) {
                for (rows, action) in [(&away, k.link.held.on_delete), (&stay, k.link.held.on_update)] {
                    if let Some(values) = let_go(&t, &k.link.keys, rows, new)? {
                        keys.push((name.clone(), k.clone(), values, action.acts()));
                    }
                }
            }
        }
        Ok(LetGo { keys, own, ran: Default::default() })
    }

    pub(crate) fn is_empty(&self) -> bool { self.keys.is_empty() }

    /// No action may have run for what it takes away, as the keys were switched off (`txn::switched_off`): a row that still names it is
    /// refused as under a key without one (23503), and not told to run again.
    pub(crate) fn none_ran(&mut self) { self.keys.iter_mut().for_each(|(.., acts)| *acts = false); }

    /// The tables it takes a key away from (`Flush::lets_go`), and those it looks in.
    pub(crate) fn parents(&self) -> Vec<String> { self.keys.iter().map(|(p, ..)| p.clone()).collect::<BTreeSet<_>>().into_iter().collect() }
    pub(crate) fn children(&self) -> Vec<String> { self.keys.iter().map(|(_, k, ..)| k.child.clone()).collect::<BTreeSet<_>>().into_iter().collect() }

    /// Having looked as of `at`: what its flush says of it (`Flush::children`), and what the next `check` starts from.
    pub(crate) fn read(&self, at: u64) -> BTreeMap<String, u64> { self.children().into_iter().map(|c| (c, at)).collect() }
    pub(crate) fn marks(&self, at: u64) -> BTreeMap<String, u64> { self.keys.iter().map(|(_, k, ..)| (k.mark(), at)).collect() }

    /// Refused (23503) while a row names a key it takes away: one of its own new rows, or one in the lake as of `at`. `from`: the
    /// keys no row named as of a commit (`marks`, `looked`), of which only what came since is looked at.
    pub(crate) async fn check(&self, lake: &Lake, at: u64, from: &BTreeMap<String, u64>) -> Result<()> {
        for (parent, k, keys, acts) in &self.keys {
            let mut found = match self.own.get(&k.child) {
                Some((_, new)) => k.named_by(lake, keys, new).await?,
                None => None,
            };
            let mine = found.is_some();
            if found.is_none() {
                let still = match from.get(&k.mark()) {
                    Some(from) => k.doubted(lake, keys, *from, at).await?,
                    None => true,
                };
                if still {
                    found = k.referred(lake, keys, &self.own, at).await?;
                }
            }
            if let Some(shown) = found {
                return Err(match *acts {
                    // (its own row, put in after the action ran, under a key that waits for COMMIT: run again, it would break it again)
                    true if mine && self.ran.contains(parent) => crate::rules::links::not_present(&k.child, &k.link, &shown),
                    true => k.unrun(parent, self.ran.contains(parent)),
                    false => k.still_referenced(parent, &shown),
                });
            }
        }
        Ok(())
    }
}

/// A statement of an open transaction took rows `old` of table `name` (its entry `stored`) away and put `new` there: refused where
/// Postgres refuses it, at the statement, so a SAVEPOINT can take that back. COMMIT looks again. (As of the statement's snapshot under
/// REPEATABLE READ, else now: under READ COMMITTED a lock may have been waited for since the snapshot, and a child deleted meanwhile
/// is no reference.)
pub(crate) async fn after(lake: &Lake, name: &str, stored: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<()> {
    if old.iter().all(|b| b.num_rows() == 0) {
        return Ok(()); // (an INSERT takes no key away)
    }
    if crate::txn::switched_off(name) {
        return Ok(()); // (its COMMIT looks, `Commit::unasked`: a RESTRICT waits too, as Postgres asks it no more than the others)
    }
    let mut let_go = LetGo::of(lake, [(name.to_string(), as_kept(stored, old, new)?)].into(), &[], &Default::default()).await?;
    // (a key that waits for COMMIT isn't asked now, but for its RESTRICT, which never waits, as in Postgres)
    if let_go.keys.iter().any(|(_, k, ..)| crate::txn::waits(&k.mark(), k.link.held.defer)) {
        let (stay, gone) = let_go.own.get(name).map(|(old, new)| parted(old, new)).transpose()?.unwrap_or_default();
        let restricts = |h: &Held| (h.on_delete == Action::Restrict && !gone.is_empty()) || (h.on_update == Action::Restrict && !stay.is_empty());
        let_go.keys.retain(|(_, k, _, acts)| *acts || restricts(&k.link.held) || !crate::txn::waits(&k.mark(), k.link.held.defer));
    }
    let_go.check(lake, crate::txn::repeatable().unwrap_or_else(|| lake.visible()), &Default::default()).await
}

/// May `stmt`, outside a transaction, make an action run: does an enforced key with one name the table it changes? Then it runs as a
/// transaction of its own, which holds what the actions change too. A table no key names is asked for its entry alone, in memory.
pub(crate) async fn acts(lake: &Lake, stmt: &Stmt) -> Result<bool> {
    if !matches!(stmt, Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_)) || crate::txn::empties() {
        return Ok(false); // (a TRUNCATE's DELETE runs none)
    }
    let Ok((None, name)) = crate::ddl::resolve(lake, &stmt.table()).await else { return Ok(false) }; // (another database's: `LetGo::check` there; one not there is refused where it was)
    let Some(p) = lake.cat.meta(&table_key(&name)).await?.filter(|p| p.kept_for.is_some()) else { return Ok(false) };
    let deletes = matches!(stmt, Stmt::Delete(..)) || matches!(stmt, Stmt::Merge(m) if m.upsert().is_none());
    // (an UPDATE of columns no key can name asks no child's entry)
    let logical = p.logical_ref();
    let nameable = logical.key.iter().chain(logical.constraints.iter().filter(|c| c.is_checked_unique()).flat_map(|c| &c.columns)).cloned().collect::<Vec<_>>();
    if !deletes && !crate::txn::sets_one(stmt, &nameable) {
        return Ok(false);
    }
    Ok(children(lake, &name, &p).await?.iter().any(|k| (deletes && k.link.held.on_delete.acts()) || (k.link.held.on_update.acts() && crate::txn::sets_one(stmt, &k.link.keys))))
}

/// `acts`, of the rows a statement of a transaction changed: is there an action to run for them?
pub(crate) async fn acting(lake: &Lake, name: &str, stored: &Arc<TableMeta>, old: &[RecordBatch], new: &[RecordBatch]) -> Result<bool> {
    if old.iter().all(|b| b.num_rows() == 0) || crate::txn::switched_off(name) {
        return Ok(false);
    }
    let (old, new) = as_kept(stored, old, new)?; // (SEQUENCE BY: an UPDATE to an earlier one changes nothing in the table)
    let (t, (stay, gone)) = (stored.rules()?, parted(&old, &new)?);
    if stay.is_empty() && gone.is_empty() {
        return Ok(false);
    }
    for k in children(lake, name, stored).await? {
        if (!gone.is_empty() && k.link.held.on_delete.acts()) || (k.link.held.on_update.acts() && moved(&t, &k.link.keys, &stay, &new)?.is_some()) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Runs what the enforced keys that name table `name` say of the rows a statement changed (`old`, `new`, kept in its transaction by
/// now): a level at a time, each action one change of a child, kept as a statement's own rows are, whose keys let go are the next
/// level's. A loop, not a call of itself, so a chain of any depth takes no stack. A cycle ends by itself: an action leaves no row
/// with the old key. RESTRICT is looked at before its level's actions; NO ACTION, and the parents the changed rows name, once all have
/// run (invariant 538): with two keys to one parent, the first action's row still names the old key by the second. `id`: the transaction.
pub(crate) async fn follow(app: &crate::app::App, name: &str, stored: &Arc<TableMeta>, old: Vec<RecordBatch>, new: Vec<RecordBatch>, id: &str, by: &crate::auth::Principal) -> Result<()> {
    let lake = &app.lake;
    let now = || crate::txn::repeatable().unwrap_or_else(|| lake.visible());
    let mut room = crate::store::memory_limit() / 4;
    let mut owed: Vec<(String, Kept, RecordBatch)> = vec![]; // (what no row may name once all have run)
    let mut made: BTreeMap<String, (Arc<TableMeta>, Vec<RecordBatch>, Vec<RecordBatch>)> = BTreeMap::new(); // (each child's old rows, and its new versions, those that stand)
    let mut level = vec![(name.to_string(), stored.clone(), old, new)];
    while !level.is_empty() {
        let mut todo = vec![];
        for (parent, p, old, new) in std::mem::take(&mut level) {
            if p.kept_for.is_none() && !crate::txn::names(&parent) {
                continue; // (no key names it: its keys' entries aren't read)
            }
            if crate::txn::switched_off(&parent) {
                continue; // (an action goes no further than a table whose keys are off: its COMMIT looks at the rows that still name these)
            }
            let (old, new) = as_kept(&p, &old, &new)?;
            let (t, (stay, gone)) = (p.rules()?, parted(&old, &new)?);
            for k in children(lake, &parent, &p).await? {
                for (action, rows, deleted) in [(k.link.held.on_delete, &gone, true), (k.link.held.on_update, &stay, false)] {
                    let lost = let_go(&t, &k.link.keys, rows, &new)?;
                    if action.acts() {
                        let keys = if deleted { went(&t, &k.link.keys, rows)? } else { moved(&t, &k.link.keys, rows, &new)? };
                        todo.extend(keys.map(|keys| (parent.clone(), k.clone(), action, keys, lost)));
                    } else if let Some(lost) = lost {
                        match action == Action::Restrict {
                            true => k.unnamed(lake, &parent, &lost, now()).await?,
                            // (a NO ACTION key that waits for COMMIT is looked at there, as its rows are kept: `LetGo::check`)
                            false if crate::txn::waits(&k.mark(), k.link.held.defer) => {}
                            false => owed.push((parent.clone(), k.clone(), lost)),
                        }
                    }
                }
            }
        }
        for (parent, k, action, keys, lost) in todo {
            let Some((meta, old, new, all)) = k.act(app, &parent, action, &keys, &mut room, by).await? else { continue };
            // (a DEFAULT may be the very key that went; a row one of the child's checks left as it was still names it; a SET DEFAULT's
            // own look never waits, as in Postgres)
            if let (true, Some(lost)) = (action == Action::SetDefault || !all, lost) {
                owed.push((parent, k.clone(), lost));
            }
            let (_, was, stand) = made.entry(k.child.clone()).or_insert_with(|| (meta.clone(), vec![], vec![]));
            *stand = parted(stand, &old)?.1; // (less the rows this action changed again or deleted: those whose ids `old` hasn't)
            stand.extend(new.iter().cloned());
            was.extend(old.iter().cloned());
            level.push((k.child.clone(), meta, old, new));
        }
    }
    for (parent, k, lost) in owed {
        k.unnamed(lake, &parent, &lost, now()).await?;
    }
    // (the changed rows' own enforced keys, which `txn::acted` left for here; after `owed`, as Postgres says a DEFAULT that went in the parent's words)
    for (child, (meta, was, rows)) in made {
        let Some(rows) = crate::rules::concat_conformed(&rows)? else { continue };
        let (mut t, mut found) = ((*meta.rules()?).clone(), Expected::default());
        t.links.retain(|l| l.enforced);
        let had = Had::of(&t, &was)?;
        Box::pin(crate::rules::links::check(&t, &child, rows, &mut found, &crate::defaults::Node::new(lake, &by.scope).over(had.as_ref()))).await?;
        crate::txn::kept_found(&child, id, found)?; // (the commits their parents were read as of: `Part::parents`)
    }
    Ok(())
}

/// What a COMMIT's node finds before it sends it (`Commit::looked`), so that its leader, in its turn, reads only the log since: the
/// keys that no row of a child names, each with the commit read. It refuses nothing: the leader looks for itself where this says
/// nothing. A COMMIT that takes no row from a table a key names reads an entry it has at hand.
pub(crate) async fn looked(lake: &Lake, rows: Vec<(&str, &[RecordBatch], &[RecordBatch])>) -> Result<BTreeMap<String, u64>> {
    let (mut own, mut lets) = (Own::new(), false);
    for (name, ..) in rows.iter().filter(|(_, old, _)| old.iter().any(|b| b.num_rows() > 0)) {
        lets |= lake.cat.meta(&table_key(name)).await?.is_some_and(|m| m.kept_for.is_some());
    }
    if !lets {
        return Ok(Default::default());
    }
    for (name, old, new) in rows {
        if let Some(m) = lake.cat.meta(&table_key(name)).await?.filter(|m| m.kept_for.is_some() || holds(m)) {
            own.insert(name.to_string(), as_kept(&m, old, new)?);
        }
    }
    let (let_go, at, mut out, mut named) = (LetGo::of(lake, own, &[], &Default::default()).await?, lake.visible(), BTreeMap::new(), BTreeSet::new());
    for (_, k, keys, _) in &let_go.keys {
        match k.referred(lake, keys, &let_go.own, at).await? {
            None => {
                out.insert(k.mark(), at);
            }
            Some(_) => {
                named.insert(k.mark()); // (two entries may share a mark: one that finds a row keeps it out)
            }
        }
    }
    for m in named {
        out.remove(&m);
    }
    Ok(out)
}

/// SET CONSTRAINTS … IMMEDIATE: what this session's transaction owes the keys `chosen` picks, asked now of the rows it keeps, as a
/// statement would have asked it: its new rows' parents, then the rows that name what it took away. 23503 as at a statement. `ran`:
/// its statements ran the keys' actions.
pub(crate) async fn now(lake: &Lake, chosen: &(dyn Fn(&str, crate::table_record::Defer) -> bool + Sync), ran: bool) -> Result<()> {
    let mut own = Own::new();
    for (name, old, new) in crate::txn::kept_rows() {
        let Some(m) = entry(lake, &name).await?.filter(|m| m.kept_for.is_some() || holds(m) || crate::txn::names(&name)) else { continue };
        own.insert(name, as_kept(&m, &old, &new)?);
    }
    // (`again` reads the parents as this session's statements do: `Node::held` takes the transaction's snapshot, and lays its rows over
    // the parent, so a key it deleted isn't held)
    again(lake, &own, &|child, l| chosen(&mark(child, &l.rule.id), l.held.defer)).await?;
    let mut let_go = LetGo::of(lake, own, &[], &Default::default()).await?;
    let_go.keys.retain(|(_, k, ..)| chosen(&k.mark(), k.link.held.defer));
    match ran {
        true => let_go.ran = let_go.parents().into_iter().collect(), // (each statement ran its actions)
        false => let_go.none_ran(),
    }
    let_go.check(lake, crate::txn::snapshot().unwrap_or_else(|| lake.visible()), &Default::default()).await
}

/// Is `body` the DO block Rails sends once its fixtures are in (`check_all_foreign_keys_valid!`, on by default in a new application)?
/// It marks every FOREIGN KEY unproven in Postgres's catalog and has each proved again, as Postgres never asked the rows put in while
/// triggers were off. Here a row in the lake has been asked, whatever was switched off, so what is left to ask is what this
/// transaction keeps (`now`). Read as that one block and nothing else: PL/pgSQL isn't run here.
pub(crate) fn rails_asks(body: &str) -> bool {
    let body = body.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
    let inner = body.strip_prefix("declare r record; begin for r in ( select format( '").and_then(|b| b.strip_suffix(") loop execute (r.constraint_check); end loop; end;"));
    inner.is_some_and(|b| {
        let proves = b.starts_with("update pg_constraint set convalidated=false where ") || b.starts_with("update pg_catalog.pg_constraint set convalidated=false where ");
        proves && b.contains(" validate constraint ") && b.trim_end().ends_with("as constraint_check from information_schema.table_constraints where constraint_type = 'foreign key'")
    })
}

/// A change's old rows, each by its `_row_id`, which its new version keeps: what the enforced FOREIGN KEYs' checks ask of them is
/// which new rows the change left with the key they had (`left`). Such a row is asked of no parent, as in Postgres: a NOT VALID key's
/// old orphan may change its other columns, and no parent of a proven key's row went without looking for it.
pub(crate) struct Had {
    rows: RecordBatch, // (the keys' columns)
    at: HashMap<i64, u32>, // (each id's place in `rows`)
}

impl Had {
    /// Of `old`, rows of table `t` a change replaces. None: no enforced key, or no old row. A row its transaction wrote before (it has no
    /// `_version`: `txn::keep`) isn't in it, so its key is asked again, as Postgres does.
    pub(crate) fn of(t: &Table, old: &[RecordBatch]) -> Result<Option<Had>> {
        let on: BTreeSet<String> = t.links.iter().filter(|l| l.enforced).flat_map(|l| l.columns.iter().cloned()).collect();
        if on.is_empty() || old.iter().all(|b| b.num_rows() == 0) {
            return Ok(None);
        }
        let old = with_ids(old).iter().map(live).collect::<Result<Vec<_>>>()?;
        let rows = columns_of(t, &on.into_iter().chain([crate::text::ROW_ID.to_string()]).collect::<Vec<_>>(), &old)?;
        let own = old.iter().flat_map(|b| {
            let v = b.column_by_name(crate::text::VERSION);
            (0..b.num_rows()).map(move |i| v.is_some_and(|v| v.is_null(i)))
        });
        let (mut at, mut again) = (HashMap::with_capacity(rows.num_rows()), vec![]);
        for ((i, id), own) in rows.column(rows.num_columns() - 1).as_primitive::<Int64Type>().iter().enumerate().zip(own) {
            match (id, own) {
                (Some(id), false) => _ = at.insert(id, i as u32),
                (Some(id), true) => again.push(id), // (an action's second change of a row, whose first is among these)
                (None, _) => {}
            }
        }
        again.iter().for_each(|id| _ = at.remove(id));
        Ok(Some(Had { rows, at }))
    }

    /// Which of `b`, new rows of the change, have the key `on` their old version had. None: none of them has an old version.
    pub(crate) fn left(&self, on: &[String], b: &RecordBatch) -> Result<Option<BooleanArray>> {
        let Some(ids) = b.column_by_name(crate::text::ROW_ID) else { return Ok(None) }; // (a MERGE's inserted rows)
        let ids = datafusion::arrow::compute::cast(ids, &DataType::Int64)?;
        let was: UInt32Array = ids.as_primitive::<Int64Type>().iter().map(|id| self.at.get(&id?).copied()).collect();
        if was.null_count() == was.len() {
            return Ok(None);
        }
        let places = on.iter().map(|c| self.rows.schema().index_of(c)).collect::<std::result::Result<Vec<_>, _>>()?;
        let had = take_record_batch(&self.rows.project(&places)?, &was)?;
        let has = crate::rules::fit::conform(b, &had.schema())?;
        let (had, has) = (keys::spelled(&had, on)?, keys::spelled(&has, on)?);
        let row = RowConverter::new(had.iter().map(|c| SortField::new(c.data_type().clone())).collect())?;
        let (had, has) = (row.convert_columns(&had)?, row.convert_columns(&has)?);
        Ok(Some((0..was.len()).map(|i| Some(was.is_valid(i) && had.row(i) == has.row(i))).collect()))
    }
}

/// Of a change's new rows, those whose key `on` it gave them: the inserted ones, and those whose old version (in `had`) had another.
fn given(had: Option<&Had>, on: &[String], new: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    new.iter().map(|b| {
        let b = live(b)?;
        Ok(match had.map(|h| h.left(on, &b)).transpose()?.flatten() {
            Some(left) => filter_record_batch(&b, &datafusion::arrow::compute::not(&left)?)?,
            None => b,
        })
    }).collect()
}

/// The rows `own` puts in tables with enforced keys, looked up again in their parents: they were sent back, as one let a key go
/// since (`Ack::stale`). Refused as the first look refuses a row (23503); else, per table, the commit each parent was read as of.
/// `which` (table, link) says which links to ask: a COMMIT that takes keys off must not refuse a row for one of them, which the
/// lake's entries still have until it is in (`mark`). Also the rows of a DEFERRABLE key that its transaction never looked up, as
/// its key waits for COMMIT (`Host::waits`): the rows it kept are looked at here, a MATCH FULL's half NULL too, whatever the
/// statements said.
pub(crate) async fn again(lake: &Lake, own: &Own, which: &(dyn Fn(&str, &Link) -> bool + Sync)) -> Result<BTreeMap<String, BTreeMap<String, u64>>> {
    let mut out = BTreeMap::new();
    for (name, (old, new)) in own {
        let Some(m) = entry(lake, name).await?.filter(|m| holds(m)) else { continue };
        let (t, mut found) = (m.rules()?, Expected::default());
        let had = Had::of(&t, old)?;
        for l in t.links.iter().filter(|l| l.enforced && which(name.as_str(), l)) {
            // (a MATCH FULL's half NULL is refused in a row that had it already, as in Postgres)
            if l.full {
                let keys = columns_of(&t, &l.columns, new)?;
                if (0..keys.num_rows()).any(|i| crate::rules::links::half(keys.columns(), i)) {
                    return Err(crate::rules::links::half_null(name, l));
                }
            }
            let keys = columns_of(&t, &l.columns, &given(had.as_ref(), &l.columns, new)?)?;
            let mut asked = crate::rules::links::named(&l.keys, tuples(keys)?.columns().to_vec())?;
            // (a parent row the same write puts in holds its key)
            if let (Some((_, theirs)), Some(p)) = (own.get(&l.parent), entry(lake, &l.parent).await?) {
                let p = p.rules()?;
                asked = filter_record_batch(&asked, &keys::absent(&asked, &columns_of(&p, &l.keys, theirs)?, &l.keys)?)?;
            }
            if asked.num_rows() == 0 {
                continue;
            }
            all_held(lake, name, l, asked, &mut found).await?;
        }
        out.insert(name.clone(), found.parents);
    }
    Ok(out)
}

/// Refused (23503) unless the parent of link `l` of table `name` holds each of `asked`; `found` says as of which commit it was read.
async fn all_held(lake: &Lake, name: &str, l: &Link, asked: RecordBatch, found: &mut Expected) -> Result<()> {
    let held = crate::rules::links::look(l, asked.clone(), found, &crate::defaults::Node::of_node(lake)).await?;
    match (0..held.len()).find(|&i| !(held.is_valid(i) && held.value(i))) {
        Some(i) => Err(crate::rules::links::not_present(name, l, &keys::shown(asked.columns(), i))),
        None => Ok(()),
    }
}

/// The most bytes of keys `files_met` asks of a parent at once: each ask is one join, so few of them read the parent.
const ASKED_AT_ONCE: usize = 32 << 20;

/// `again`, for a bulk write's rows, which are in `files` of table `name`, whose entry is `m`: each distinct key its enforced
/// FOREIGN KEYs name is asked of its parent, all in one join while they fit `ASKED_AT_ONCE`. It reads the keys' columns of those
/// files alone. Each node asks for the files it wrote, as it has written them (`write::write_rows_as`), and the leader once more
/// where a parent let a key go since. A key of the table's own is not asked here: its parents may be in another node's files, so it
/// is asked once every share is in (`write::settled`).
pub(crate) async fn files_met(lake: &Lake, name: &str, m: &Arc<TableMeta>, files: &[DataFile]) -> Result<BTreeMap<String, u64>> {
    let (t, files, ctx, mut found) = (m.rules()?, files.iter().collect::<Vec<_>>(), lake.session(), Expected::default());
    for l in t.links.iter().filter(|l| l.enforced && l.parent != name) {
        let (mut fields, mut columns) = (Vec::<Field>::new(), vec![]);
        for (i, n) in l.columns.iter().enumerate() {
            let stored = &t.column(n).with_context(|| format!("no column {n}"))?.stored; // (the files hold stored names)
            if !fields.iter().any(|f| f.name() == stored) {
                fields.push(Field::new(stored, t.schema.field_with_name(n)?.data_type().clone(), true));
            }
            columns.push(ident(stored).alias(format!("__c{i}")));
        }
        let whole = fields.iter().map(|f| ident(f.name()).is_not_null()).reduce(|a, b| a.and(b)).context("a link has columns")?;
        let schema: SchemaRef = Arc::new(Schema::new(fields));
        let rows = crate::query::files_once(lake, &ctx, &files, m, &schema).await?;
        let mut keys = rows.filter(whole)?.select(columns)?.distinct()?.execute_stream().await?;
        let (mut asked, mut bytes) = (vec![], 0);
        loop {
            let next = keys.next().await.transpose()?;
            let last = next.is_none();
            if let Some(b) = next {
                bytes += crate::answer::size(&b);
                asked.push(crate::rules::links::named(&l.keys, b.columns().to_vec())?);
            }
            if !asked.is_empty() && (last || bytes >= ASKED_AT_ONCE) {
                let all = concat_batches(&asked[0].schema(), &asked)?;
                (asked, bytes) = (vec![], 0);
                all_held(lake, name, l, all, &mut found).await?;
            }
            if last {
                break;
            }
        }
    }
    Ok(found.parents)
}

impl Entries<'_> {
    /// Table `name`'s entry as this COMMIT writes it, changed by `f`: in `moved` (by its key), else in `defined`, else in `altered`;
    /// else the lake's, which is changed into `altered`. `name` is the table's name after the commit.
    pub(crate) async fn change(&mut self, lake: &Lake, name: &str, f: impl FnOnce(&mut TableMeta)) -> Result<()> {
        if let Some((_, bytes)) = self.moved.iter_mut().find(|(k, _)| *k == table_key(name)) {
            let mut m = serde_json::from_slice::<TableMeta>(bytes.as_slice())?;
            f(&mut m);
            *bytes = json(&m);
            return Ok(());
        }
        if let Some((_, m)) = self.defined.iter_mut().chain(self.altered.iter_mut()).find(|(n, _)| n.as_str() == name) {
            f(Arc::make_mut(m));
            return Ok(());
        }
        let Some(meta) = lake.cat.meta(&table_key(name)).await? else { return Err(coded("40001", format!("relation \"{name}\" was dropped meanwhile"))) };
        let mut m = (*meta).clone();
        f(&mut m);
        self.altered.push((name.to_string(), Arc::new(m)));
        Ok(())
    }

    /// The entry `name` has as this COMMIT writes it so far (`change`'s order), else the lake's.
    pub(crate) async fn get(&self, lake: &Lake, name: &str) -> Result<Arc<TableMeta>> {
        if let Some((_, bytes)) = self.moved.iter().find(|(k, _)| *k == table_key(name)) {
            return Ok(Arc::new(serde_json::from_slice::<TableMeta>(bytes.as_slice())?));
        }
        if let Some((_, m)) = self.defined.iter().chain(self.altered.iter()).find(|(n, _)| n.as_str() == name) {
            return Ok(m.clone());
        }
        match lake.cat.meta(&table_key(name)).await? {
            Some(m) => Ok(m),
            None => Err(coded("40001", format!("relation \"{name}\" was dropped meanwhile"))),
        }
    }
}

/// Puts each key in its child's entry (at its place, `at`, a hidden table's not having it yet) and marks its parent's `kept_for`, in
/// the entries this COMMIT writes (`e`), with the renames of `renames` followed (`ddl::follow`). Once every key is in, each key's
/// `then` (child, then parent) is read from `e`: `proved` looks at those, after `moved` and `defined` are given away.
pub(crate) async fn keyed(lake: &Lake, keys: &mut [Made], renames: &[(&str, &str)], e: &mut Entries<'_>) -> Result<()> {
    for k in keys.iter() {
        let (at, link) = (k.at, k.link.clone());
        e.change(lake, &k.to, |m| {
            if let Some(at) = at {
                let n = at.min(m.constraints.len());
                m.constraints.insert(n, link.clone());
            }
            crate::ddl::follow(m, renames);
        })
        .await?;
        e.change(lake, &k.parent, |m| m.kept_for = Some(link.id.clone())).await?;
    }
    for k in keys.iter_mut() {
        k.then = Some((e.get(lake, &k.to).await?, e.get(lake, &k.parent).await?));
    }
    Ok(())
}

/// The rows of `name` in the lake now (`now`, its entry, None for a table made here) that the commit leaves, as a SELECT of `k0, k1, …`,
/// the columns `cols` (SQL names in `then`, the entry the commit writes): without those it takes away (`own`'s old ones, anti-joined). A
/// column `now` hasn't, one the commit added, is a NULL of its type with `full`; else no row there is of use: None, as for no table.
/// The batch it reads (`__pondra_gone_{tag}`) is returned to register.
pub(crate) fn there(name: &str, now: Option<&TableMeta>, then: &Arc<TableMeta>, cols: &[String], full: bool, own: Option<&(Vec<RecordBatch>, Vec<RecordBatch>)>, tag: &str) -> Result<Option<(String, Vec<(String, RecordBatch)>)>> {
    let table = then.rules()?;
    let stored = cols.iter().map(|c| then.stored(c).map(str::to_string).with_context(|| format!("no column {c}"))).collect::<Result<Vec<String>>>()?;
    let Some(now) = now else { return Ok(None) };
    let sel: Option<Vec<String>> = stored.iter().enumerate().map(|(i, s)| match now.live().any(|(x, _, _)| x == s.as_str()) {
        true => Some(format!("t.{} AS k{i}", quoted(now.name_of(s)))),
        false => full.then(|| format!("arrow_cast(NULL, '{}') AS k{i}", then.col(s).map_or("", |c| c.sql_type()))), // (typed: a CHECK may call a function of it)
    }).collect();
    let Some(sel) = sel else { return Ok(None) };
    // (the rows the commit takes away, by the key they had: what tells them is `then`'s, as `own` has them)
    let gone = own.map(|(old, new)| taken(then, &table, old, new)).transpose()?.filter(|b| b.num_rows() > 0);
    let key = match now.key.is_empty() {
        true => vec![crate::text::ROW_ID.to_string()],
        false => now.sql_key(),
    };
    let (anti, batches) = match gone {
        Some(g) => {
            let on = g.schema().fields().iter().zip(&key).map(|(f, k)| format!("o.{} = t.{}", quoted(f.name()), quoted(k))).collect::<Vec<_>>().join(" AND ");
            (format!(" LEFT ANTI JOIN __pondra_gone_{tag} AS o ON {on}"), vec![(format!("__pondra_gone_{tag}"), g)])
        }
        None => (String::new(), vec![]),
    };
    Ok(Some((format!("SELECT {} FROM {} AS t{anti}", sel.join(", "), crate::write::sql_name(name)), batches)))
}

/// One side of a key once the commit is in: the rows it leaves (`there`), then those it puts there (`own`'s new ones), as one SELECT of
/// `k0, k1, …`, the key's values. None: the side has no row that names a value. Its batches (`__pondra_gone_{tag}`, `__pondra_new_{tag}`) are returned to register.
pub(crate) fn side_of(name: &str, now: Option<&TableMeta>, then: &Arc<TableMeta>, cols: &[String], full: bool, own: Option<&(Vec<RecordBatch>, Vec<RecordBatch>)>, tag: &str) -> Result<Option<(String, Vec<(String, RecordBatch)>)>> {
    let (mut parts, mut batches) = (vec![], vec![]);
    if let Some((sql, b)) = there(name, now, then, cols, full, own, tag)? {
        parts.push(sql);
        batches.extend(b);
    }
    if let Some((_, new)) = own {
        let table = then.rules()?;
        let rows = columns_of(&table, cols, new)?;
        if rows.num_rows() > 0 {
            let sel = cols.iter().enumerate().map(|(i, c)| format!("{} AS k{i}", quoted(c))).collect::<Vec<_>>().join(", ");
            parts.push(format!("SELECT {sel} FROM __pondra_new_{tag}"));
            batches.push((format!("__pondra_new_{tag}"), rows));
        }
    }
    Ok(match parts.is_empty() {
        true => None,
        false => Some((parts.join(" UNION ALL "), batches)),
    })
}

/// Refused (23503) unless every row that names a parent by one of `keys` has it once this commit is in: the child's rows as of `at` but
/// those it takes away, and those it puts there (`own`, by the lake's names now), against the parent's the same way. Of an
/// `unproven` key's child the lake's rows aren't asked, but for a hidden table's.
pub(crate) async fn proved(lake: &Lake, keys: &[Made], own: &Own, at: u64) -> Result<()> {
    for k in keys {
        let (then_c, then_p) = k.then.as_ref().context("a key not yet in its entries")?;
        let parent_now = &k.link.references.as_ref().context("a key names no parent")?.0;
        let table_c = then_c.rules()?;
        let Some(link) = table_c.links.iter().find(|l| l.rule.id == k.link.id) else { continue }; // (dropped since)
        let now_c = match k.link.held.unproven && !crate::sys::hidden(&k.child) {
            true => None,
            false => lake.cat.meta(&table_key(&k.child)).await?,
        };
        let now_p = lake.cat.meta(&table_key(parent_now)).await?;
        let Some((child_sql, mut batches)) = side_of(&k.child, now_c.as_deref(), then_c, &link.columns, link.full, own.get(k.child.as_str()), "c")? else { continue };
        let (parent_sql, parent_batches) = match side_of(parent_now, now_p.as_deref(), then_p, &link.keys, link.full, own.get(parent_now.as_str()), "p")? {
            Some(side) => side,
            None => (format!("SELECT * FROM ({child_sql}) AS x WHERE false"), vec![]), // (a parent with no row names nothing)
        };
        batches.extend(parent_batches);
        let n = link.columns.len();
        let on = (0..n).map(|i| format!("p.k{i} = c.k{i}")).collect::<Vec<_>>().join(" AND ");
        let some = (0..n).map(|i| format!("c.k{i} IS NOT NULL")).collect::<Vec<_>>().join(match link.full { true => " OR ", false => " AND " });
        let cols = (0..n).map(|i| format!("c.k{i}")).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT {cols} FROM ({child_sql}) AS c LEFT ANTI JOIN ({parent_sql}) AS p ON {on} WHERE {some} LIMIT 1");
        let ctx = crate::constraints::every_row(lake, &sql, at).await?;
        for (name, b) in batches {
            ctx.register_batch(&name, b)?;
        }
        let found = crate::engine::sql(&ctx, &sql).await?.collect().await?;
        if let Some(b) = found.iter().find(|b| b.num_rows() > 0) {
            // (a row with a NULL among its key's values is a MATCH FULL breach, which no parent can fix)
            return Err(match b.columns().iter().any(|c| !c.is_valid(0)) {
                true => crate::rules::links::half_null(&k.to, link),
                false => crate::rules::links::not_present(&k.to, link, &keys::shown(b.columns(), 0)),
            });
        }
    }
    Ok(())
}

/// The tables the keys stand on, by their names now, and each one's deleted rows table (`sys::deleted`): what the COMMIT's flush says
/// it read whole (`Flush::children`), so a write to any of them that came meanwhile is sent back (`Ack::behind`).
pub(crate) fn sides(keys: &[Made]) -> Vec<String> {
    let names: BTreeSet<String> = keys.iter().flat_map(|k| [Some(k.child.clone()), k.link.references.as_ref().map(|(p, _)| p.clone())]).flatten().flat_map(|n| [crate::sys::deleted(&n), n]).collect();
    names.into_iter().collect()
}

/// Does `stmt` make an enforced FOREIGN KEY: a CREATE TABLE that says one, or an ALTER TABLE that adds one?
pub(crate) fn enforces(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Create(c) => !c.temporary && enforced_in(c),
        Stmt::Ddl(ds) => ds.iter().any(|d| {
            let mut d = d;
            while let Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } = d { d = &**then; } // (IF EXISTS wraps it)
            match d {
                Ddl::Constraint { change: crate::constraints::Change::Add(k, _), .. } => k.is_held_link(),
                Ddl::Constraint { change: crate::constraints::Change::Alter { enforced: Some(true), .. }, .. } => true,
                Ddl::Object(crate::objects::Op::OrAlterTable { sql, .. }) => crate::write::parse(sql).is_some_and(|made| enforces(&made)),
                _ => false,
            }
        }),
        _ => false,
    }
}

/// `enforces`, of a CREATE TABLE's own words (one whose constraints don't read is left to its own refusal, later).
pub(crate) fn enforced_in(c: &datafusion::sql::sqlparser::ast::CreateTable) -> bool {
    let read = crate::rules::create::carried(c).and_then(|(_, links)| crate::rules::create::constraints_of(c, &crate::text::object(&c.name), &links));
    read.is_ok_and(|all| all.iter().any(|k| k.is_held_link()))
}

/// A lake's table may name no session's temporary table in an enforced key: its rows are gone with the session (42P16, Postgres's words).
pub(crate) fn permanent(k: &Constraint) -> Result<()> {
    match k.references.as_ref().filter(|_| k.is_held_link()) {
        Some((parent, _)) if crate::temp::made(parent).is_some() => Err(coded("42P16", "constraints on permanent tables may reference only permanent tables")),
        _ => Ok(()),
    }
}

/// May an enforced key of `child` name `parent` (its entry `p`)? Not a table whose rows go by themselves or are another object's: a
/// TTL takes rows away as files are merged, and a materialized view's or a topic's table is written past the look for its children.
pub(crate) async fn may_be_named(lake: &Lake, child: &str, parent: &str, p: &TableMeta) -> Result<()> {
    let short = crate::text::split(parent).1;
    if parent != child {
        crate::ddl::table_only(lake, parent, "referenced").await.map_err(|e| coded("42809", format!("referenced relation \"{short}\" is not a table: {e:#}")))?;
    }
    if p.ttl.is_some() {
        return Err(coded("0A000", format!("{short}'s TTL takes its rows away without asking who names them: write NOT ENFORCED, or ALTER TABLE {short} RESET (ttl) first")));
    }
    Ok(())
}

/// What an enforced key just put on table `child` (its entry `m`, not kept yet; `id`: that key's, None: every one it has) needs of the
/// tables it names: the puts for the commit that keeps it, which say that a key names them (`TableMeta::kept_for`), and the hold of
/// their appends, dropped once that commit is in. Leader, under the lake's whole lock.
///
/// A row of a parent on its way without having looked for children is in before the hold is answered, or sent again after it, when it
/// meets `kept_for`. A parent's row that went before the key did, unmarked, is in no look as of a commit before it: the parent is
/// marked as letting a key go now, so a transaction that read it earlier looks again (`Part::parents`).
pub(crate) async fn marked(lake: &Lake, child: &str, m: &mut TableMeta, id: Option<&str>) -> Result<(Vec<(String, Vec<u8>)>, Option<crate::log::Hold>)> {
    let mut named: BTreeMap<String, String> = m.links().filter(|c| c.enforced && id.is_none_or(|i| i == c.id)).filter_map(|c| Some((c.references.as_ref()?.0.clone(), c.id.clone()))).collect();
    if let Some(id) = named.remove(child) {
        m.kept_for = Some(id);
    }
    if named.is_empty() {
        return Ok((vec![], None));
    }
    let Some(crate::log::To::Local(seq)) = lake.to.get() else { bail!("a FOREIGN KEY is made by the leader") };
    let parents: Vec<String> = named.keys().cloned().collect();
    let hold = seq.hold(&parents).await?;
    crate::log::let_go(lake, &parents);
    seq.block().await?; // (a commit, which takes the marks)
    let mut puts = vec![];
    for (parent, id) in named {
        let mut p = lake.cat.get::<TableMeta>(&table_key(&parent)).await?.ok_or_else(|| coded("42P01", format!("relation \"{parent}\" does not exist")))?;
        p.kept_for = Some(id);
        puts.push((table_key(&parent), json(&p)));
    }
    Ok((puts, Some(hold)))
}

/// Leader, under the lake's whole lock, the commit in that took off or dropped the enforced keys table entry `was` had: each table they
/// named that no enforced key names any more says so, and takes a door's delete markers again. (Its failure is told, not returned: a
/// mark that stays refuses those markers until the next key to the table goes, and lets nothing in.)
pub(crate) async fn let_off(lake: &Lake, was: &TableMeta) {
    if holds(was) {
        crate::write::landed("telling the tables its FOREIGN KEYs named", let_off_in(lake, was).await);
    }
}

async fn let_off_in(lake: &Lake, was: &TableMeta) -> Result<()> {
    let parents: BTreeSet<&String> = was.links().filter(|c| c.enforced).filter_map(|c| c.references.as_ref()).map(|(p, _)| p).collect();
    for parent in parents {
        let Some(mut p) = lake.cat.get::<TableMeta>(&table_key(parent)).await?.filter(|p| p.kept_for.is_some()) else { continue };
        if children(lake, parent, &Arc::new(p.clone())).await?.is_empty() {
            p.kept_for = None;
            lake.cat.commit(vec![(table_key(parent), json(&p))], &[]).await?;
        }
    }
    Ok(())
}

/// `what` ("swapped", "replaced") puts other rows under table `name` (its entry `m`) at once, and nothing looks at them: refused while
/// it has an enforced key, or one names it.
pub(crate) async fn in_no_key(lake: &Lake, name: &str, m: &TableMeta, what: &str) -> Result<()> {
    let mut found = m.links().find(|c| c.enforced).map(|c| (c.name.clone(), name.to_string()));
    if found.is_none() && m.kept_for.is_some() {
        found = children(lake, name, &Arc::new(m.clone())).await?.into_iter().next().map(|k| (k.link.rule.name, k.child));
    }
    let Some((constraint, table)) = found else { return Ok(()) };
    Err(coded("0A000", format!("{name} can't be {what} while {} is enforced: ALTER TABLE {table} DROP CONSTRAINT {constraint}, and ADD it again after", crate::ddl::link_label(&constraint, &table))))
}

/// The enforced keys that name table `name` (its entry `m`) by what its UNIQUE or PRIMARY KEY `unique` alone keeps, as a refusal names
/// them: it can't go while there are any.
pub(crate) async fn rest_on(lake: &Lake, name: &str, m: &TableMeta, unique: &str) -> Result<Vec<String>> {
    let mut less = m.logical();
    match crate::constraints::is_key(name, m, unique) {
        true => less.key.clear(),
        false => less.constraints.retain(|c| c.name != unique),
    }
    let left = left_by(lake, name, m, &less).await?;
    Ok(left.iter().flat_map(|(child, keys)| keys.iter().map(move |k| crate::ddl::link_label(k, child))).collect())
}

/// The enforced keys that name table `name` (its entry `m`) by columns that `then`, its entry to be, keeps unique no more: each table
/// that has some, and their names.
pub(crate) async fn left_by(lake: &Lake, name: &str, m: &TableMeta, then: &TableMeta) -> Result<BTreeMap<String, Vec<String>>> {
    let mut left: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if m.kept_for.is_none() && crate::txn::links_to(name).is_empty() {
        return Ok(left);
    }
    let l = then.logical_ref();
    let same = |a: &[String], keys: &[String]| a.len() == keys.len() && a.iter().all(|c| keys.contains(c));
    let kept = |keys: &[String]| same(&l.key, keys) || l.constraints.iter().any(|c| c.is_checked_unique() && same(&c.columns, keys));
    for k in children(lake, name, &Arc::new(m.clone())).await? {
        if !kept(&k.link.keys) {
            left.entry(k.child).or_default().push(k.link.rule.name.clone());
        }
    }
    Ok(left)
}

/// Is `column` (SQL's name) one that an enforced key of table `name` (its entry `m`) has, or names in the table itself?
pub(crate) fn keyed_on(m: &TableMeta, name: &str, column: &str) -> bool {
    let has = |list: &[String]| list.iter().any(|c| c == column);
    m.logical_ref().links().filter(|c| c.enforced).any(|c| has(c.columns.as_slice()) || c.references.as_ref().is_some_and(|(p, keys)| p == name && has(keys.as_slice())))
}

/// `TRUNCATE` of `tables` (as SQL names them) without a table whose enforced key names one is refused, whatever rows that holds, as
/// Postgres refuses it. The child is named to one who knows it is there.
pub(crate) async fn truncatable(lake: &Lake, tables: &[String], scope: &crate::rights::Scope) -> Result<()> {
    let own = |t: &String| crate::temp::own(&Stmt::Delete(t.clone(), None));
    let ours: Vec<String> = tables.iter().filter(|t| !own(*t)).filter_map(|t| crate::ddl::local(lake, t)).collect();
    for parent in &ours {
        let Some(p) = entry(lake, parent).await?.filter(|p| p.kept_for.is_some()) else { continue };
        let Some(k) = children(lake, parent, &p).await?.into_iter().find(|k| !ours.contains(&k.child)) else { continue };
        let (short, child) = (crate::text::split(parent).1, crate::text::split(&k.child).1);
        let why = match scope.knows(&k.child) {
            true => format!("table \"{child}\" references \"{short}\" (truncate table \"{child}\" at the same time, or use TRUNCATE ... CASCADE)"),
            false => format!("another table references \"{short}\""),
        };
        return Err(coded("0A000", format!("cannot truncate a table referenced in a foreign key constraint: {why}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};

    /// A table of `cols` (Int64 each), keyed by `key`, as an entry is made.
    fn table(cols: &[&str], key: &[&str]) -> Arc<TableMeta> {
        let mut m = TableMeta::with_columns(cols.iter().map(|c| (c.to_string(), "Int64".to_string())).collect());
        m.key = key.iter().map(|k| k.to_string()).collect();
        Arc::new(m)
    }

    /// Rows of Int64 columns, each `Some` or NULL.
    fn rows(cols: &[(&str, Vec<Option<i64>>)]) -> RecordBatch {
        RecordBatch::try_from_iter(cols.iter().map(|(n, v)| (*n, Arc::new(Int64Array::from(v.clone())) as datafusion::arrow::array::ArrayRef))).unwrap()
    }

    /// A swap of two keys takes none away: each is still there, moved. A NULL in one of two key columns names nothing, so
    /// taking that row away takes no key away; a key with no NULL is taken away.
    #[test]
    fn let_go_takes_away_only_the_keys_no_row_still_has() -> Result<()> {
        let m = table(&["id", "v"], &["id"]);
        let t = m.rules()?;
        let on = ["id".to_string()];
        let (a, b) = (rows(&[("id", vec![Some(1), Some(2)]), ("v", vec![Some(10), Some(20)])]), rows(&[("id", vec![Some(2), Some(1)]), ("v", vec![Some(20), Some(10)])]));
        assert!(let_go(&t, &on, &[a.clone()], &[b])?.is_none(), "a swap lets nothing go");
        let gone = let_go(&t, &on, &[a], &[])?.expect("2 is taken away");
        assert_eq!(gone.num_rows(), 2);
        let m = table(&["x", "y", "v"], &["x", "y"]);
        let t = m.rules()?;
        let on = ["x".to_string(), "y".to_string()];
        let nul = rows(&[("x", vec![Some(1)]), ("y", vec![None]), ("v", vec![Some(0)])]);
        assert!(let_go(&t, &on, &[nul], &[])?.is_none(), "a NULL in one column is no key");
        Ok(())
    }

    /// A row marked `_deleted` was not a key any more to take away: its values are not among those the table had.
    #[test]
    fn let_go_ignores_a_deleted_row() -> Result<()> {
        let m = table(&["id", "_deleted"], &["id"]);
        let t = m.rules()?;
        let on = ["id".to_string()];
        let gone = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as datafusion::arrow::array::ArrayRef), ("_deleted", Arc::new(BooleanArray::from(vec![true])))]).unwrap();
        assert!(let_go(&t, &on, &[gone], &[])?.is_none());
        Ok(())
    }

    /// A key given twice in one change is kept once, its last row: of the rows a keyed table keeps, one per key.
    #[test]
    fn as_kept_keeps_one_row_per_key() -> Result<()> {
        let m = table(&["id", "v"], &["id"]);
        let new = rows(&[("id", vec![Some(1), Some(1)]), ("v", vec![Some(1), Some(2)])]);
        let (old_out, new_out) = as_kept(&m, &[], &[new])?;
        assert!(old_out.is_empty());
        assert_eq!(new_out.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        Ok(())
    }

    /// A table of `id`, `v` and `ts` (or `_deleted`), keyed by `id`, with `order` (SEQUENCE BY) as given: rows as `cols` give them.
    fn kept_table(cols: &[(&str, &str)], order: Option<&str>) -> TableMeta {
        let mut m = TableMeta::with_columns(cols.iter().map(|(c, t)| (c.to_string(), t.to_string())).collect());
        m.key = vec!["id".into()];
        m.order = order.map(str::to_string);
        m
    }

    /// One row of `id`, `v` and a third column `name` (`_deleted`, or the SEQUENCE BY column), as `kept_table` names them.
    fn kept_row(id: i64, v: i64, name: &str, third: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef), ("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef), (name, third)]).unwrap()
    }

    /// A marked row takes its key's old row away and lands nowhere, so the old row goes back: a delete marker is a change of the
    /// key, not a row the table keeps.
    #[test]
    fn as_kept_a_marked_row_takes_its_keys_old_row_away() -> Result<()> {
        let m = kept_table(&[("id", "Int64"), ("v", "Int64"), ("_deleted", "Boolean")], None);
        let old = kept_row(1, 10, "_deleted", Arc::new(BooleanArray::from(vec![false])));
        let marked = kept_row(1, 0, "_deleted", Arc::new(BooleanArray::from(vec![true])));
        let (old_out, new_out) = as_kept(&m, &[old], &[marked])?;
        assert_eq!(old_out.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "the old row goes back");
        assert_eq!(new_out.iter().map(|b| b.num_rows()).sum::<usize>(), 0, "the marked row lands nowhere");
        Ok(())
    }

    /// `Entries::change` finds a table where this COMMIT put it (`moved`, `defined`, `altered`), and else reads the lake's entry and puts
    /// the change in `altered`, once: a COMMIT's writes of one table are never split across two of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn entries_change_finds_a_table_where_the_commit_put_it() -> Result<()> {
        let lake = Lake::open(&format!("memory://links-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.commit(vec![(table_key("lake"), json(&*table(&["id"], &["id"])))], &[]).await?;
        let mut moved = vec![(table_key("m"), json(&*table(&["a"], &[])))];
        let mut defined = vec![("d".to_string(), table(&["b"], &[]))];
        let mut altered = vec![];
        {
            let mut e = Entries { moved: &mut moved, defined: &mut defined, altered: &mut altered };
            e.change(&lake, "m", |m| m.order = Some("m1".into())).await?;
            assert_eq!(e.get(&lake, "m").await?.order.as_deref(), Some("m1"), "found in moved");
            e.change(&lake, "d", |m| m.order = Some("d1".into())).await?;
            assert_eq!(e.get(&lake, "d").await?.order.as_deref(), Some("d1"), "found in defined");
            e.change(&lake, "lake", |m| m.order = Some("l1".into())).await?;
            assert_eq!(e.get(&lake, "lake").await?.order.as_deref(), Some("l1"), "read from the lake and put in altered");
            e.change(&lake, "lake", |m| m.order = Some("l2".into())).await?;
            assert_eq!(e.get(&lake, "lake").await?.order.as_deref(), Some("l2"), "found in altered");
        }
        assert_eq!((moved.len(), defined.len(), altered.len()), (1, 1, 1), "no table is put twice");
        assert_eq!(defined[0].1.order.as_deref(), Some("d1"));
        Ok(())
    }

    /// With SEQUENCE BY a new row older than the old one of its key replaces nothing, so the old row is not taken away; a newer one
    /// does replace it. The order says which of two versions is the current one, whatever order they arrive in.
    #[test]
    fn as_kept_an_older_new_row_takes_nothing_away() -> Result<()> {
        let m = kept_table(&[("id", "Int64"), ("v", "Int64"), ("ts", "Int64")], Some("ts"));
        let old = kept_row(1, 10, "ts", Arc::new(Int64Array::from(vec![5])));
        let (old_out, new_out) = as_kept(&m, &[old.clone()], &[kept_row(1, 20, "ts", Arc::new(Int64Array::from(vec![3])))])?;
        assert_eq!(old_out.iter().map(|b| b.num_rows()).sum::<usize>(), 0, "the old row stays");
        assert_eq!(new_out.iter().map(|b| b.num_rows()).sum::<usize>(), 0, "the older row lands nowhere");
        let (old_out, new_out) = as_kept(&m, &[old], &[kept_row(1, 30, "ts", Arc::new(Int64Array::from(vec![7])))])?;
        assert_eq!(old_out.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "a newer row replaces it");
        assert_eq!(new_out.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        Ok(())
    }

    /// A change's old rows are told apart by `_row_id`: an updated row stays, a row no new version keeps is gone, and a MERGE's
    /// inserted batch (no `_row_id`) takes nothing away.
    #[test]
    fn parted_tells_the_rows_that_stay_from_those_gone() -> Result<()> {
        let old = rows(&[("id", vec![Some(1), Some(2)]), ("v", vec![Some(10), Some(20)]), ("_row_id", vec![Some(1), Some(2)])]);
        let updated = rows(&[("id", vec![Some(1)]), ("v", vec![Some(11)]), ("_row_id", vec![Some(1)])]);
        let (stay, gone) = parted(&[old.clone()], &[updated.clone()])?;
        assert_eq!(stay.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "1 is updated, so it stays");
        assert_eq!(gone.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "2 is deleted");
        let inserted = rows(&[("id", vec![Some(3)]), ("v", vec![Some(30)])]);
        let (stay, gone) = parted(&[old], &[inserted, updated])?;
        assert_eq!(stay.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "the inserted batch changes nothing of 1");
        assert_eq!(gone.iter().map(|b| b.num_rows()).sum::<usize>(), 1, "a batch without _row_id names no row kept");
        Ok(())
    }

    /// `moved` pairs each row whose key changed, with the value it had and the one it has: a swap moves both rows, a key that stays
    /// moves none, a NULL before names nothing, and of two key columns the one that changed is a move.
    #[test]
    fn moved_pairs_each_row_whose_key_changed() -> Result<()> {
        let m = table(&["id", "v"], &["id"]);
        let t = m.rules()?;
        let on = ["id".to_string()];
        let was = rows(&[("id", vec![Some(1), Some(2)]), ("_row_id", vec![Some(1), Some(2)])]);
        let swapped = rows(&[("id", vec![Some(2), Some(1)]), ("_row_id", vec![Some(1), Some(2)])]);
        let pair = moved(&t, &on, &[was], &[swapped])?.expect("a swap moves both rows");
        assert_eq!(pair.num_rows(), 2);
        assert_eq!(pair.num_columns(), 2, "the key as it had it, and as it has it");
        let kept = rows(&[("id", vec![Some(1)]), ("_row_id", vec![Some(1)])]);
        assert!(moved(&t, &on, &[kept.clone()], &[kept])?.is_none(), "a key that stays moves nothing");
        let nul = rows(&[("id", vec![None]), ("_row_id", vec![Some(1)])]);
        let one = rows(&[("id", vec![Some(5)]), ("_row_id", vec![Some(1)])]);
        assert!(moved(&t, &on, &[nul], &[one])?.is_none(), "a NULL before names no key, so nothing moves");
        let m = table(&["x", "y", "v"], &["x", "y"]);
        let t = m.rules()?;
        let on = ["x".to_string(), "y".to_string()];
        let was = rows(&[("x", vec![Some(1)]), ("y", vec![Some(2)]), ("_row_id", vec![Some(1)])]);
        let is = rows(&[("x", vec![Some(1)]), ("y", vec![Some(3)]), ("_row_id", vec![Some(1)])]);
        let one = moved(&t, &on, &[was], &[is])?.expect("y changed, so the key moved");
        assert_eq!(one.num_rows(), 1);
        assert_eq!(one.num_columns(), 4, "x and y, as it had them and as it has them");
        Ok(())
    }
}
