//! The table as a write's rules see it, built in every form: a node makes one from its catalog entry
//! (`TableMeta::rules`), and a page will from its own definitions. Names are SQL's, as rows reach the rules;
//! only `Column::stored` keeps the name a file or the log holds a column under. Nothing here reads files,
//! storage or the catalog, so the rules over it (`shape`) run the same in a browser as on a node.
pub mod alter;
pub mod create;
pub mod fit;
pub mod keys;
pub mod links;
pub mod rows;
pub mod said;
pub mod txn;
pub mod typed;
pub mod types;
pub mod whole;

use pondra_base::sorts::Sorts;
#[cfg(feature = "lake")]
use crate::store::TableMeta;
use anyhow::{ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;

pub use crate::table_record::{Column, Expect, Link, OnViolation, Planned, PlannedRules, Table};



/// The plans of `checks` (in this order) for `schema`, made in `base` at the first call. None for a CHECK planned at each
/// write (`fit::breaking`): one whose plan wouldn't hold for later rows (`fit::plan`), one that doesn't plan (its write
/// says why), and every one in a session other than the one they were made in.
fn planned_of(p: &Planned, base: &SessionContext, schema: &SchemaRef, checks: &[&str]) -> Vec<Option<Arc<dyn PhysicalExpr>>> {
    let made = p.0.get_or_init(|| (base.session_id(), checks.iter().map(|c| fit::plan(base, schema, c).ok().filter(|p| p.1).map(|p| p.0)).collect()));
    match made.0 == base.session_id() && made.1.len() == checks.len() {
        true => made.1.clone(),
        false => vec![None; checks.len()],
    }
}

/// `rows`, as the table holds them, through its checks that keep or leave out a row (`expected`, planned once): the rows
/// kept, and what the checks found. `shape` decides with it, and so does a change whose new rows were shaped as an
/// upsert's proposal (`How::Proposed`).
pub fn decide(t: &Table, name: &str, rows: RecordBatch, base: &SessionContext) -> Result<(RecordBatch, Expected)> {
    expected(&t.expect, name, rows, false, base, Some((&t.planned_expect, &t.typed)))
}

/// What a change's old rows (`old`, under SQL's names) take back from the totals of the table's whole-table rules
/// (`whole::Partials::taken`), added to `found`: committed with the change, as its new rows' are.
pub fn taken(t: &Table, old: &[RecordBatch], base: &SessionContext, found: &mut Expected) -> Result<()> {
    if !t.expect.iter().any(|e| e.on == OnViolation::Keep) || old.iter().all(|b| b.num_rows() == 0) {
        return Ok(());
    }
    let plans = whole::planned(&t.expect, base, &t.typed, &t.planned_expect.whole)?;
    for b in old.iter().filter(|b| b.num_rows() > 0) {
        whole::add(found, &t.expect, &plans, &fit::conform(b, &t.schema)?.with_schema(t.typed.clone())?, true)?;
    }
    Ok(())
}

/// The columns a loading door's rows left out, for `shape`: none when no column has a DEFAULT (`fills`), else each column
/// with a DEFAULT that `given` doesn't name (by SQL's name).
pub fn left_out(t: &Table, given: &[String]) -> LeftOut {
    match t.fills() {
        true => LeftOut::Columns(t.columns.iter().filter(|c| c.default.is_some() && !given.contains(&c.name)).map(|c| c.name.clone()).collect()),
        false => LeftOut::None,
    }
}

/// A write's rows as they come: by position (`INSERT INTO t VALUES …`), by name with the columns or rows that left a column
/// out (`LeftOut`, a loading door's), or whole, in the table's columns already (an UPDATE's or MERGE's new versions).
pub enum Rows {
    Positional(RecordBatch),
    Named(RecordBatch, LeftOut),
    Whole(RecordBatch),
}

/// Which rows left a column out, so its DEFAULT fills them: none, every row of these columns, or the rows each mask says.
pub enum LeftOut {
    None,
    Columns(Vec<String>),
    PerRow(HashMap<String, BooleanArray>),
}

/// JSON lines: for each default's column, the rows whose object hasn't the key.
#[cfg(feature = "lake")]
pub fn absent_keys(meta: &TableMeta, lines: &[u8]) -> Result<std::collections::HashMap<String, BooleanArray>> {
    let names: Vec<String> = meta.list().columns.iter().filter(|c| c.default.is_some()).map(|c| c.name.clone()).collect();
    let mut out: std::collections::HashMap<String, Vec<bool>> = names.iter().map(|n| (n.clone(), vec![])).collect();
    for v in serde_json::Deserializer::from_slice(lines).into_iter::<serde_json::Value>() {
        let v = v?;
        for n in &names {
            out.get_mut(n).expect("a name").push(v.get(n).is_none());
        }
    }
    Ok(out.into_iter().map(|(k, v)| (k, BooleanArray::from(v))).collect())
}

/// What the rows are for, which says whether `shape` looks for a key given twice among them (step 8): a plain INSERT (`Insert`:
/// it looks, when the table's key is checked); rows whose writer looks for that itself, later (`Load`: a loading door's, an
/// INSERT whose key check comes after its row locks, R8, or after it asks whether its job is in, and a temporary table's INSERT,
/// whose key is checked over all its rows, R6); or an UPDATE's or MERGE's new versions (`Change`); or an upsert's proposed
/// rows (`Proposed`: as `Load`'s, but the checks that keep or leave out a row are decided on the rows the upsert writes, a new
/// row or a new version, once: `change::decided`, `txn::change`).
#[derive(Clone, Copy)]
pub enum How {
    Insert,
    Load,
    Change,
    Proposed,
}

/// Rows `shape` made, and the table they were made for: only `rules` makes one.
#[derive(Clone)]
pub struct Shaped {
    rows: RecordBatch,
    table: Arc<Table>,
    expected: Expected,
    derived: Vec<(String, RecordBatch)>,
}

impl Shaped {
    /// The rows, as the table holds them.
    pub fn rows(&self) -> &RecordBatch { &self.rows }

    /// What the table's checks that keep or leave out a row found in them (`expected`), to commit with them.
    pub fn expected(&self) -> &Expected { &self.expected }

    /// The rows and what their checks found, taken out of the `Shaped`: whoever commits the rows commits the findings with
    /// them, or refuses the write (`Expected::unreached`).
    pub fn into_parts(self) -> (RecordBatch, Expected) { (self.rows, self.expected) }

    /// The rows their checks' findings make, as their write's commit takes them (`log::Append::also`): set by the caller that
    /// knows the write (`Writer::queue`, `views::table_checked`), and sent again with the rows.
    pub fn derived(&self) -> &[(String, RecordBatch)] { &self.derived }

    /// These rows, with the rows their findings make (`derived`).
    pub fn with_derived(mut self, derived: Vec<(String, RecordBatch)>) -> Shaped {
        self.derived = derived;
        self
    }

    /// These rows, their enforced FOREIGN KEYs' parents looked up again as of `parents` (`links::again`). The rows are the
    /// ones shaped before, so only what the parents held of them changes: a sender sent back for a key let go is not shaped again.
    #[cfg(feature = "lake")]
    pub(crate) fn read_at(mut self, parents: BTreeMap<String, u64>) -> Shaped {
        self.expected.parents = parents;
        self
    }

    /// The table the rows were shaped for.
    pub fn table(&self) -> &Arc<Table> { &self.table }
}

#[cfg(feature = "lake")] // (the log takes shaped rows: `log::ShapedRows`)
impl crate::log::ShapedRows for Shaped {
    fn made_for(&self) -> &Arc<Table> { &self.table }
    fn derived(&self) -> &[(String, RecordBatch)] { &self.derived }
    fn into_rows(self) -> (RecordBatch, bool) { (self.rows, !self.expected.is_empty()) }
    fn parents(&self) -> BTreeMap<String, u64> { self.expected.parents.clone() }
}

/// What a form gives the rules that only it has: the session a CHECK is planned in, and a DEFAULT's values.
pub trait Host: Sync {
    /// The session a CHECK is planned in (a node's `defaults::BASE`).
    fn base(&self) -> &SessionContext;

    /// `n` values of a DEFAULT, `expr` as SQL writes it, each row its own (`uuid()`, `nextval('t_id_seq')`), as type `t`, the
    /// column's: cast as `fit::strict` casts a write's values, refusing what won't go.
    fn values(&self, expr: &str, n: usize, t: &datafusion::arrow::datatypes::DataType) -> impl Future<Output = Result<ArrayRef>> + Send;

    /// Which rows of `values` (one per key, its columns named as `keys`, the parent's names) a live row of `parent` holds:
    /// a FOREIGN KEY's probe (`links`). Only a lake's tables have links (their leader sets them), so a host without a lake
    /// (a page) refuses.
    fn held(&self, parent: &str, _keys: &[String], _values: RecordBatch) -> impl Future<Output = Result<BooleanArray>> + Send {
        let parent = parent.to_string();
        async move { Err(crate::codes::coded("0A000", format!("a reference to {parent} is checked on a node: write the rows from a node, which holds the links"))) }
    }

    /// The commit a `held` asked from now on reads as of, or an earlier one. 0: before every commit, which the sequencer sends back.
    fn reads_at(&self) -> u64 { 0 }

    /// Waits until this node has what its leader has; does it read a later commit than `_seen` now (`look`).
    fn caught_up(&self, _seen: u64) -> impl Future<Output = Result<bool>> + Send { async { Ok(false) } }

    /// Whether the write this host serves spans more batches than the one being decided (a bulk write's streams): then a
    /// self-reference's rows are checked at the statement's end, over all of them (`write::settled`), and so are an enforced
    /// FOREIGN KEY's (`links::files_met`), not batch by batch (`links::check`). False: each batch is the whole write (a door's batch, a change's rows: one batch each).
    fn spans(&self) -> bool { false }

    /// Does `link` of table `name` wait for the COMMIT of the transaction these rows are kept in, which looks at every row it kept
    /// (`links::again`)? False: it is looked at now.
    fn waits(&self, _name: &str, _link: &Link) -> bool { false }

    /// Which of `rows`, a change's new rows, it left with the key of the enforced `link` they had: those are asked of no parent
    /// (`links::Had`). None: none of them, as of an INSERT's.
    fn left(&self, _link: &Link, _rows: &RecordBatch) -> Result<Option<BooleanArray>> { Ok(None) }
}

/// `batches` as one batch, each conformed to the first one's schema (or, where some have `_row_id`, the first of those: a new row's is
/// NULL, and a schema without it would read the updated rows as deleted). A bare concat fails when nullability differs. None: no
/// batches. A self-referencing table's rows are decided as one batch, so a parent in another batch of them is held.
pub(crate) fn concat_conformed(batches: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    let Some(first) = batches.iter().find(|b| b.column_by_name(crate::text::ROW_ID).is_some()).or(batches.first()).map(|b| b.schema()) else { return Ok(None) };
    // (a column is nullable in the one schema when any batch's is: the batches' nullability can differ, as a bare concat fails on)
    let fields = first.fields().iter().map(|f| {
        let nullable = batches.iter().any(|b| b.schema().field_with_name(f.name()).map_or(true, |x| x.is_nullable()));
        datafusion::arrow::datatypes::Field::new(f.name(), f.data_type().clone(), nullable)
    }).collect::<Vec<_>>();
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
    let conformed = batches.iter().map(|b| fit::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
    Ok(Some(datafusion::arrow::compute::concat_batches(&schema, &conformed)?))
}

/// A write's rows through the table's rules that keep, leave out or count a row, in order: row rules, then its links (each
/// asks `host` once), then whole-table totals over the rows kept. A table with no links is `decide`, as it was.
pub async fn decided<H: Host>(t: &Table, name: &str, rows: RecordBatch, host: &H) -> Result<(RecordBatch, Expected)> {
    if t.links.is_empty() {
        return decide(t, name, rows, host.base());
    }
    let base = host.base();
    let wholes = match t.expect.is_empty() {
        true => Arc::new(vec![]),
        false => whole::planned(&t.expect, base, &t.typed, &t.planned_expect.whole)?,
    };
    let (rows, mut found) = row_rules(&t.expect, name, rows, false, base, Some((&t.planned_expect, &t.typed)), &wholes)?;
    let rows = Box::pin(links::check(t, name, rows, &mut found, host)).await?;
    add_wholes(&mut found, &t.expect, &wholes, &rows, Some((&t.planned_expect, &t.typed)))?;
    Ok((rows, found))
}

/// A rule as a row it left out gives its reason (`pondra.rejects`' `reason`), the one writer of it: a link's rule's check is
/// its clause (`Constraint::clause`, `FOREIGN KEY (…) REFERENCES …`), given as it is; a check's condition as `CHECK (…)`.
/// (No condition starts with FOREIGN KEY: FOREIGN is a word SQL reserves.)
pub fn reason(e: &Expect) -> String {
    match e.check.starts_with("FOREIGN KEY (") {
        true => e.check.clone(),
        false => format!("CHECK ({})", e.check),
    }
}

/// `rows` with each column's DEFAULT in the rows a write left the column out of: `left_out(column)` says which (None: none).
/// A column with no DEFAULT is not asked about, since `left_out` may be costly. Each value is cast to the column's type.
pub async fn fill<H: Host>(t: &Table, rows: RecordBatch, left_out: impl Fn(&str) -> Option<BooleanArray>, host: &H) -> Result<RecordBatch> {
    if !t.fills() || rows.num_rows() == 0 {
        return Ok(rows);
    }
    let n = rows.num_rows();
    let mut columns = rows.columns().to_vec();
    for (i, f) in rows.schema().fields().iter().enumerate() {
        let Some(default) = t.column(f.name()).and_then(|c| c.default.as_deref()) else { continue };
        let Some(mask) = left_out(f.name()).filter(|m| m.true_count() > 0 && m.len() == n) else { continue };
        let ty = t.schema.field_with_name(f.name())?.data_type();
        let values = host.values(default, n, ty).await?;
        columns[i] = match mask.true_count() == n {
            true => values, // (every row left it out: a load without the column)
            false => datafusion::arrow::compute::kernels::zip::zip(&mask, &values, &columns[i])?,
        };
    }
    Ok(RecordBatch::try_new(rows.schema(), columns)?)
}

/// A mask of `n` rows, every one set: a column every row left out (a bit each, not a `bool`: a bulk INSERT's 8,192-row
/// batches built one for each column with a DEFAULT, 15 instructions a row).
fn every(n: usize) -> BooleanArray { BooleanArray::new(datafusion::arrow::buffer::BooleanBuffer::new_set(n), None) }

/// The rules a write's rows meet once their shape is right, over the table as it is, in the order Postgres meets them: an
/// enum's labels and a held type's values (`typed::check`), then each NOT NULL column (23502), then each CHECK (`fit::breaking`,
/// planned in `base`, 23514) in the order of its name, as Postgres sorts a table's CHECKs (so a row breaking two names the
/// first by name). `name` is the table's, for the words. `rows` are under SQL's names when `sql_names`, else under the stored
/// ones. A row whose delete marker is set passes the CHECKs and the NOT NULLs.
pub fn checks(t: &Table, name: &str, rows: &RecordBatch, sql_names: bool, base: &SessionContext) -> Result<()> {
    if !t.ruled() || rows.num_rows() == 0 {
        return Ok(());
    }
    let deleted = rows.column_by_name("_deleted").and_then(|d| d.as_boolean_opt().cloned());
    let marker = |i: usize| deleted.as_ref().is_some_and(|d| d.is_valid(i) && d.value(i));
    typed::check(t, rows, sql_names, &marker)?;
    for c in t.columns.iter().filter(|c| c.not_null) {
        let Some(col) = rows.column_by_name(if sql_names { &c.name } else { &c.stored }).filter(|col| col.null_count() > 0) else { continue };
        if (0..col.len()).any(|i| col.is_null(i) && !marker(i)) {
            let e = crate::codes::coded("23502", format!("{name}.{} is NOT NULL, and a row gives it no value", c.name));
            return Err(crate::codes::About::column(name, &c.name).on(e));
        }
    }
    if !t.checks.is_empty() {
        let mut ordered: Vec<&(String, String)> = t.checks.iter().collect(); // (by name: Postgres's order, `strcmp` on the names)
        ordered.order_by(|a, b| a.0.cmp(&b.0));
        // (under SQL's names, every column there: one a write leaves out is NULL, which passes)
        let named = match sql_names || !t.mapped {
            true => rows.clone(),
            false => {
                let fields: Vec<_> = rows
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| {
                        let sql = t.columns.iter().find(|c| c.stored == *f.name()).map_or(f.name().as_str(), |c| c.name.as_str());
                        Arc::new(f.as_ref().clone().with_name(sql))
                    })
                    .collect();
                RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(fields)), rows.columns().to_vec())?
            }
        };
        let all = fit::conform(&named, &t.schema)?.with_schema(t.typed.clone())?; // (marked as the column types are: a jsonb compares as one)
        let plans = planned_of(&t.planned, base, &t.typed, &ordered.iter().map(|(_, c)| c.as_str()).collect::<Vec<_>>());
        for ((check, condition), planned) in ordered.into_iter().zip(plans) {
            let bad = match planned {
                Some(p) => fit::refused(&p, &all, condition)?,
                None => match fit::plan(base, &all.schema(), condition)? {
                    (_, false) if written() => continue, // (asked when its statement wrote the row: `committing`)
                    (p, _) => fit::refused(&p, &all, condition)?,
                },
            };
            if (0..bad.len()).any(|i| bad.value(i) && !marker(i)) {
                return Err(refused(name, check, &format!("CHECK ({condition})")));
            }
        }
    }
    Ok(())
}

/// The 23514 a row of the table `name` that breaks `check` gives, in Postgres's words (the table with no schema), and why.
fn refused(name: &str, check: &str, why: &str) -> anyhow::Error {
    let e = crate::codes::Violation(format!("new row for relation \"{}\" violates check constraint \"{check}\": {why}", crate::text::split(name).1), "23514");
    crate::codes::About::constraint(name, check).on(e.into())
}

tokio::task_local! {
    static WRITTEN: ();
}

/// `f`, a COMMIT writing rows its transaction's statements shaped (`shape`), whose CHECKs met each row as its statement wrote it:
/// a CHECK whose answer can change (one calling `now()`) isn't asked again with the commit's time, as Postgres asks a CHECK
/// only when a row is written. (`CHECK (until > now())` and `INSERT … now() + '2 s'`, committed 3 s later, was refused.) The
/// others are asked again, as before: their answer is the same.
pub fn committing<F: Future>(f: F) -> impl Future<Output = F::Output> { WRITTEN.scope((), f) } // (not an `async fn`: its future would hold `f` twice)

/// Are the rows being checked ones a transaction's statements shaped (`committing`)?
fn written() -> bool { WRITTEN.try_with(|_| ()).is_ok() }

/// A write's rows as the table holds them, once checked (`typed::as_held`, then `checks`): what the bulk INSERT's stream runs
/// on each batch, and what a log or a commit runs again on rows already shaped. Rows that break nothing come back as they
/// were, with the same arrays.
pub fn checked(t: &Table, name: &str, rows: RecordBatch, sql_names: bool, base: &SessionContext) -> Result<RecordBatch> {
    // (every door's rows and SQL's new ones come here; a DELETE's own markers don't: they are looked at as rows that go, `links`)
    if t.kept_for.is_some() && rows.column_by_name("_deleted").and_then(|d| d.as_boolean_opt()).is_some_and(|d| d.true_count() > 0) {
        return Err(crate::codes::coded("0A000", format!("{name}: a row marked _deleted takes its key away, and a FOREIGN KEY that Pondra enforces names this table: DELETE FROM {name} looks for the rows that name it (or make the key NOT ENFORCED)")));
    }
    let rows = typed::as_held(t, rows, sql_names)?;
    checks(t, name, &rows, sql_names, base)?;
    Ok(rows)
}

/// `checked`, as the log checks a door's rows (`log::Checks::rows`): by SQL's names, in the base session.
#[cfg(feature = "lake")]
pub fn logged(t: &Table, name: &str, rows: RecordBatch) -> Result<RecordBatch> { checked(t, name, rows, true, crate::defaults::base()) }

/// What a write's checks that keep or leave out a row found (`expected`): plain data, no storage, so the rules run alike in
/// every form. The caller that knows the write's producer makes it the rows `pondra$expectations` and `pondra$rejects`
/// keep (`views::checked_rows`), which commit with the write's rows.
#[derive(Clone, Default, Debug)]
pub struct Expected {
    /// Each check some row broke, with how many rows did, in the checks' order.
    pub counts: Vec<(Expect, i64)>,
    /// The rows the checks left out (`OnViolation::Drop`), each with the first check, in order, that left it out.
    pub dropped: Option<(RecordBatch, Vec<Expect>)>,
    /// Each whole-table rule's partial rows (`whole::Partials`): what the write's rows add to its running totals, or take
    /// back from them (a change's old rows).
    pub wholes: Vec<(Expect, RecordBatch)>,
    /// Each parent an enforced FOREIGN KEY of its rows was looked up in, with the commit it was read as of, the earliest
    /// (`log::Part::parents`): no finding, so `is_empty` doesn't ask of it, and `nothing` does.
    pub parents: BTreeMap<String, u64>,
}

/// `more`'s parents with `mine`: read twice, a parent was read as of the earlier commit.
pub(crate) fn earliest(mine: &mut BTreeMap<String, u64>, more: impl IntoIterator<Item = (String, u64)>) { for (t, at) in more { mine.entry(t).and_modify(|n| *n = (*n).min(at)).or_insert(at); } }

impl Expected {
    /// Did no row break a check, and does the write add nothing to a whole-table rule's totals?
    pub fn is_empty(&self) -> bool { self.counts.is_empty() && self.wholes.is_empty() }

    /// Is there nothing to say: no finding, and no parent read? (`is_empty` is about findings only.)
    pub fn nothing(&self) -> bool { self.is_empty() && self.parents.is_empty() }

    /// These findings and `more`'s, as one write's: each check's counts summed, the rows left out together.
    pub fn add(&mut self, more: Expected) -> Result<()> {
        earliest(&mut self.parents, more.parents);
        for (e, n) in more.counts {
            match self.counts.iter_mut().find(|(x, _)| *x == e) {
                Some((_, m)) => *m += n,
                None => self.counts.push((e, n)),
            }
        }
        self.dropped = match (self.dropped.take(), more.dropped) {
            (Some((a, mut why)), Some((b, more_why))) => {
                why.extend(more_why);
                Some((datafusion::arrow::compute::concat_batches(&a.schema(), &[a.clone(), fit::conform(&b, &a.schema())?])?, why))
            }
            (a, b) => a.or(b),
        };
        for (e, b) in more.wholes {
            match self.wholes.iter_mut().find(|(x, _)| *x == e) {
                Some((_, a)) => *a = whole::combined(&datafusion::arrow::compute::concat_batches(&a.schema(), &[a.clone(), b])?)?,
                None => self.wholes.push((e, b)),
            }
        }
        Ok(())
    }

    /// At a write whose commit doesn't take the findings yet (step 9 Q1a-2's paths): refused when there are any, so no count
    /// or row left out is lost. No table has such checks before Q1a-3 brings their words.
    pub fn unreached(&self, table: &str) -> Result<()> {
        match self.is_empty() {
            true => Ok(()),
            false => Err(crate::codes::coded("0A000", format!("{table}'s EXPECT and ON VIOLATION DROP ROW checks don't reach this way of writing yet"))),
        }
    }
}

/// What a write's checks found (`Expected`), as it goes where its rows are committed: a transaction keeps it to its COMMIT,
/// and a bulk write's node sends it with its files (`write::Checked`). Each check's count, and the rows left out as base64
/// Arrow IPC, each with the place in `counts` of the check that left it out.
#[cfg(feature = "lake")]
#[derive(Clone, Default, Debug, serde::Serialize, serde::Deserialize)]
pub struct Found {
    counts: Vec<(Expect, i64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dropped: Option<(String, Vec<u32>)>,
    /// Each whole-table rule's partial rows, as base64 Arrow IPC.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    wholes: Vec<(Expect, String)>,
    /// As `Expected::parents`: as of which commit each parent was read.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) parents: BTreeMap<String, u64>,
}

#[cfg(feature = "lake")]
impl Found {
    pub fn of(e: Expected) -> Result<Found> {
        use base64::Engine;
        let dropped = match e.dropped {
            Some((rows, why)) => {
                let at = why.iter().map(|w| e.counts.iter().position(|(c, _)| c == w).map(|i| i as u32).context("a row left out by a check not counted")).collect::<Result<Vec<_>>>()?;
                // (a small one uncompressed: a ZSTD context costs more than a few rows' bytes save; `query::read_ipc` reads both)
                let bytes = match rows.get_array_memory_size() < 1 << 20 {
                    true => crate::answer::ipc(std::slice::from_ref(&rows))?,
                    false => crate::log::encode_ipc(std::slice::from_ref(&rows))?,
                };
                Some((base64::engine::general_purpose::STANDARD.encode(bytes), at))
            }
            None => None,
        };
        let wholes = e.wholes.into_iter().map(|(r, b)| Ok((r, base64::engine::general_purpose::STANDARD.encode(crate::answer::ipc(&[b])?)))).collect::<Result<_>>()?;
        Ok(Found { counts: e.counts, dropped, wholes, parents: e.parents })
    }

    pub fn expected(&self) -> Result<Expected> {
        use base64::Engine;
        let dropped = match &self.dropped {
            Some((rows, at)) => {
                let rows = crate::query::read_ipc(&base64::engine::general_purpose::STANDARD.decode(rows)?)?;
                let schema = rows.first().map(|b| b.schema()).context("a write's rows left out")?;
                let why = at.iter().map(|&i| self.counts.get(i as usize).map(|(e, _)| e.clone()).context("a row left out by a check not counted")).collect::<Result<Vec<_>>>()?;
                Some((datafusion::arrow::compute::concat_batches(&schema, &rows)?, why))
            }
            None => None,
        };
        let mut wholes = vec![];
        for (r, b) in &self.wholes {
            let rows = crate::query::read_ipc(&base64::engine::general_purpose::STANDARD.decode(b)?)?;
            let schema = rows.first().map(|b| b.schema()).context("a whole-table rule's partial rows")?;
            wholes.push((r.clone(), datafusion::arrow::compute::concat_batches(&schema, &rows)?));
        }
        Ok(Expected { counts: self.counts.clone(), dropped, wholes, parents: self.parents.clone() })
    }
}

/// A check's name when it is given none (M1), as Postgres names one: its object's name, the one column its condition reads
/// (when it reads exactly one), and `check`, or `expect` for an EXPECT; a number after it while `taken` says so
/// (`orders_amount_check`, `orders_check1`). A table's and a view's checks are named by this alone.
pub fn check_name(object: &str, check: &str, on: OnViolation, taken: &dyn Fn(&str) -> bool) -> String {
    use datafusion::sql::sqlparser::ast::Expr;
    let mut read: Vec<String> = vec![];
    if let Ok(e) = crate::parsed::expression(check) {
        let _ = crate::walk::visit_expressions(&e, |x| {
            let c = match x {
                Expr::Identifier(i) => Some(crate::text::ident(i)),
                Expr::CompoundIdentifier(p) => p.last().map(crate::text::ident),
                _ => None,
            };
            if let Some(c) = c.filter(|c| !read.contains(c)) {
                read.push(c);
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    let word = if on == OnViolation::Keep { "expect" } else { "check" };
    let column = (read.len() == 1).then(|| read.remove(0));
    let base = [Some(object.to_string()).filter(|o| !o.is_empty()), column, Some(word.to_string())].into_iter().flatten().collect::<Vec<_>>().join("_");
    free_name(&base, taken)
}

/// `base`, or the first of `base1`, `base2`, … that `taken` doesn't hold: how Postgres numbers a name it gives on a clash.
pub fn free_name(base: &str, taken: &dyn Fn(&str) -> bool) -> String {
    (0u32..).map(|n| if n == 0 { base.to_string() } else { format!("{base}{n}") }).find(|c| !taken(c)).unwrap_or_else(|| base.to_string())
}

/// Why a table's CHECK can't be `check`, where it says who asks (`current_user`, `session_user`, `current_role`): it is worked out
/// where rows are written, for many users' at once, and no one's name is at hand there. It was the name of whoever made the table,
/// for every user's rows. (A DEFAULT's is its writer's: `path::written_by`.)
fn who_asks(check: &str) -> Option<anyhow::Error> {
    let e = crate::parsed::expression(check).ok()?; // (one that doesn't parse is refused by its planning)
    let mut said = None;
    let _ = crate::walk::visit_expressions(&e, |x| {
        said = crate::path::who_word(x);
        if said.is_some() { std::ops::ControlFlow::Break(()) } else { std::ops::ControlFlow::Continue(()) }
    });
    said.map(|word| crate::codes::coded("0A000", format!("a CHECK can't say {word} yet: give the column its writer's name by a DEFAULT (owner TEXT DEFAULT {word}), or write the condition in the INSERT's query")))
}

/// Why an expression can't be a row's rule, in Postgres's words and codes, `words` being what it is (`check constraint`, or
/// `transform expression` for an ALTER COLUMN … TYPE's USING): a subquery (0A000), a window call (42P20), an aggregate (42803)
/// and a call that gives rows (0A000); of a check, who asks too (`who_asks`). A check's aggregate goes in EXPECT, and its subquery is step 9's. None: a row's rule.
pub fn not_a_row_rule(check: &str, words: &str) -> Option<anyhow::Error> {
    use datafusion::sql::sqlparser::ast::{Expr, ObjectName};
    let e = crate::parsed::expression(check).ok()?; // (one that doesn't parse is refused by its planning)
    let of_check = words == "check constraint"; // (a check's own hints; the others are Postgres's words alone)
    if let Some(refused) = of_check.then(|| who_asks(check)).flatten() {
        return Some(refused);
    }
    let plural = format!("{words}s");
    let name_of = |n: &ObjectName| n.0.last().map(|p| p.to_string().trim_matches('"').to_lowercase()).unwrap_or_default();
    let aggregate = |n: &ObjectName| {
        use datafusion::execution::FunctionRegistry;
        crate::defaults::base().udaf(&name_of(n)).is_ok()
    };
    let set_returning = |n: &ObjectName| matches!(name_of(n).as_str(), "generate_series" | "unnest");
    let mut why = None;
    let _ = crate::walk::visit_expressions(&e, |x| {
        why = match x {
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                let hint = if of_check { " (a check reading another table comes with step 9 Q1c)" } else { "" };
                Some(crate::codes::coded("0A000", format!("cannot use subquery in {words}{hint}")))
            }
            Expr::Function(f) if f.over.is_none() && aggregate(&f.name) => {
                let hint = if of_check { ": an aggregate goes in EXPECT (…), whose totals are kept as each commit lands" } else { "" };
                Some(crate::codes::coded("42803", format!("aggregate functions are not allowed in {plural}{hint}")))
            }
            Expr::Function(f) if f.over.is_some() => Some(crate::codes::coded("42P20", format!("window functions are not allowed in {plural}"))),
            Expr::Function(f) if f.over.is_none() && set_returning(&f.name) => Some(crate::codes::coded("0A000", format!("set-returning functions are not allowed in {plural}"))),
            _ => None,
        };
        if why.is_some() { std::ops::ControlFlow::Break(()) } else { std::ops::ControlFlow::Continue(()) }
    });
    why
}


/// `rows` through `rules`, in their order (a table's `expect`, a view's): a row a `Drop` check breaks leaves the batch, and
/// each check some row breaks is counted (a `Keep` check only counts). A `Fail` check refuses the write (23514), unless
/// `filling` (a view's rows that were there when it was made: left out and kept instead). A row breaks a check when its
/// condition is false (NULL passes, as with a CHECK); a row marked `_deleted` breaks none, as `checks` has it. `planned`:
/// the checks' plans over `schema`, made once (a table's `planned_expect`); None plans each one now (a view's).
pub fn expected(rules: &[Expect], name: &str, rows: RecordBatch, filling: bool, base: &SessionContext, planned: Option<(&PlannedRules, &SchemaRef)>) -> Result<(RecordBatch, Expected)> {
    if rules.is_empty() || rows.num_rows() == 0 {
        return Ok((rows, Expected::default()));
    }
    // (a whole-table rule adds the rows it keeps to its totals, after the row rules: `whole`)
    let wholes = match planned {
        Some((p, schema)) => whole::planned(rules, base, schema, &p.whole)?,
        // (a view's rules, planned for these rows: of them only its whole-table rules have ids, `views::create`)
        None if rules.iter().any(|e| !e.id.is_empty()) => whole::planned(rules, base, &rows.schema(), &Default::default())?,
        None => Arc::new(vec![None; rules.len()]),
    };
    let (kept, mut found) = row_rules(rules, name, rows, filling, base, planned, &wholes)?;
    add_wholes(&mut found, rules, &wholes, &kept, planned)?;
    Ok((kept, found))
}

/// The row rules of `rules` (those that no whole-table rule is, `wholes`) over `rows`, in their order: the rows kept, and what
/// their checks found. See `expected`.
fn row_rules(rules: &[Expect], name: &str, rows: RecordBatch, filling: bool, base: &SessionContext, planned: Option<(&PlannedRules, &SchemaRef)>, wholes: &[Option<Arc<whole::Partials>>]) -> Result<(RecordBatch, Expected)> {
    let mut found = Expected::default();
    let row_rules: Vec<usize> = (0..rules.len()).filter(|&r| wholes[r].is_none()).collect();
    if row_rules.is_empty() || rows.num_rows() == 0 {
        return Ok((rows, found)); // (a table with links and no row rule: nothing to plan or conform)
    }
    // (a delete marker breaks no check, as `checks` has it; a NULL marker is none)
    let markers = rows.column_by_name("_deleted").and_then(|d| d.as_boolean_opt()).map(|d| match d.null_count() {
        0 => d.clone(),
        _ => datafusion::arrow::compute::prep_null_mask_filter(d), // (which takes a NULL as false, and wants some)
    });
    let plans = match planned {
        Some((p, schema)) => Some((planned_of(&p.rows, base, schema, &row_rules.iter().map(|&r| rules[r].check.as_str()).collect::<Vec<_>>()), fit::conform(&rows, schema)?)),
        None => None,
    };
    let n = rows.num_rows();
    let (mut keep, mut why) = (vec![true; n], vec![None::<usize>; n]);
    for (k, &r) in row_rules.iter().enumerate() {
        let e = &rules[r];
        let bad = match &plans {
            Some((plans, all)) => match &plans[k] {
                Some(p) => fit::refused(p, all, &e.check)?,
                None => fit::breaking(base, all, &e.check)?,
            },
            None => fit::breaking(base, &rows, &e.check)?,
        };
        let bad = match &markers {
            Some(m) => datafusion::arrow::compute::kernels::boolean::and_not(&bad, m)?,
            None => bad,
        };
        let broke = bad.true_count();
        if broke == 0 {
            continue;
        }
        if e.on == OnViolation::Fail && !filling {
            return Err(refused(name, &e.name, &reason(e)));
        }
        if e.on != OnViolation::Keep {
            for i in bad.values().set_indices() {
                if keep[i] {
                    (keep[i], why[i]) = (false, Some(r));
                }
            }
        }
        found.counts.push((e.clone(), broke as i64));
    }
    let kept = match keep.iter().all(|k| *k) {
        true => rows,
        false => {
            let left: BooleanArray = keep.iter().map(|k| Some(!k)).collect();
            found.dropped = Some((datafusion::arrow::compute::filter_record_batch(&rows, &left)?, why.iter().flatten().map(|&r| rules[r].clone()).collect()));
            datafusion::arrow::compute::filter_record_batch(&rows, &keep.into())?
        }
    };
    Ok((kept, found))
}

/// Adds the whole-table rules' totals over `kept` (the rows the row rules kept) to `found`; nothing when no rule is one.
fn add_wholes(found: &mut Expected, rules: &[Expect], wholes: &[Option<Arc<whole::Partials>>], kept: &RecordBatch, planned: Option<(&PlannedRules, &SchemaRef)>) -> Result<()> {
    if wholes.iter().any(Option::is_some) {
        let rows = match planned {
            Some((_, schema)) => fit::conform(kept, schema)?, // (as its totals were planned: the table's columns)
            None => kept.clone(),
        };
        whole::add(found, rules, wholes, &rows, false)?;
    }
    Ok(())
}

/// A write's rows, shaped for the table they go into, in the order every door runs them (§3 of the design, steps 1 to 8):
/// fitted to the table's columns, DEFAULTs for the columns a row left out, held forms written and checked, and, for a plain
/// INSERT into a keyed table, no key given twice. `name` is the table's, for the refusals' words. (Boxed where it is made,
/// step 16: one copy of its body for each host, not one in each codegen unit that awaits it.)
pub fn shape<'a, H: Host>(t: &'a Arc<Table>, name: &'a str, rows: Rows, how: How, host: &'a H) -> futures::future::BoxFuture<'a, Result<Shaped>> {
    Box::pin(shape_body(t, name, rows, how, host))
}

/// `shape`'s body, as its box polls it.
async fn shape_body<H: Host>(t: &Arc<Table>, name: &str, rows: Rows, how: How, host: &H) -> Result<Shaped> {
    let rows = match rows {
        Rows::Positional(batch) => {
            let (batch, padded) = fit::fit_with(&t.schema, &batch)?;
            match padded.is_empty() {
                true => batch,
                false => {
                    let n = batch.num_rows();
                    fill(t, batch, |c| padded.iter().any(|p| p == c).then(|| every(n)), host).await?
                }
            }
        }
        Rows::Named(batch, left_out) => {
            let n = batch.num_rows();
            match left_out {
                LeftOut::None => fit::conform(&batch, &t.schema)?,
                LeftOut::Columns(columns) => {
                    // (a column every row left out and the batch doesn't hold is made of its DEFAULT's values, not of NULLs
                    // `fill` then replaces: a bulk INSERT's left-out columns were made twice, 13 instructions a row)
                    let mut made = HashMap::new();
                    for c in t.columns.iter().filter(|c| n > 0 && columns.contains(&c.name) && batch.column_by_name(&c.name).is_none()) {
                        if let Some(default) = c.default.as_deref() {
                            made.insert(c.name.as_str(), host.values(default, n, t.schema.field_with_name(&c.name)?.data_type()).await?);
                        }
                    }
                    let given = |c: &str| batch.column_by_name(c).is_some();
                    let left = |c: &str| columns.iter().any(|x| x == c) && given(c); // (one the batch holds anyway: filled)
                    let conformed = fit::conform_with(&batch, &t.schema, |c| made.remove(c))?;
                    fill(t, conformed, |c| left(c).then(|| every(n)), host).await?
                }
                LeftOut::PerRow(masks) => fill(t, fit::conform(&batch, &t.schema)?, |c| masks.get(c).cloned(), host).await?,
            }
        }
        Rows::Whole(batch) => batch,
    };
    let rows = checked(t, name, rows, true, host.base())?;
    let (rows, expected) = match how {
        How::Proposed => (rows, Expected::default()),
        _ => decided(t, name, rows, host).await?,
    };
    if matches!(how, How::Insert) && t.key_checked {
        keys::once(name, &t.key_name, &t.key, &rows)?;
    }
    Ok(Shaped { rows, table: t.clone(), expected, derived: vec![] })
}

/// A keyed table's change as `Shaped` rows: `rows`, which `shape` made for `t` (a change's new rows, `How::Change`), and `gone`,
/// the old rows the change marks deleted, which `shape` never saw (`change::upserts_shaped`). Each `gone` batch is written
/// through `typed::as_held`, as `shape` writes a row's held forms, so the log holds the markers as the table would. No marker
/// is exempt from it, though `checks` exempts markers from NOT NULL and CHECK: a row written before 6abfd77 keeps its jsonb
/// text as it was written, so a marker can hold a form that `as_held` would change, or refuse. Only the markers' jsonb columns
/// are rewritten; the new rows are as `shape` left them. Batches conform to the first one's schema, as `change::upserts` makes them.
/// `expected`: what the change's checks found in its new rows (`txn::change`), which commit with it: with every new version
/// left out and its old row kept (`change::kept_back`), the change has no rows, and is the table's columns, empty.
#[cfg(feature = "lake")]
pub(crate) fn with_markers(t: &Arc<Table>, rows: Vec<RecordBatch>, gone: Vec<RecordBatch>, expected: Expected) -> Result<Shaped> {
    let mut all = rows;
    for g in gone {
        all.push(typed::as_held(t, g, true)?);
    }
    let Some(s) = all.first().map(|b| b.schema()) else {
        ensure!(!expected.is_empty(), "a change with no rows");
        return Ok(Shaped { rows: RecordBatch::new_empty(t.schema.clone()), table: t.clone(), expected, derived: vec![] });
    };
    let conformed = all.iter().map(|b| fit::conform(b, &s)).collect::<Result<Vec<_>>>()?;
    Ok(Shaped { rows: datafusion::arrow::compute::concat_batches(&s, &conformed)?, table: t.clone(), expected, derived: vec![] })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    /// A table of `columns` (each with its type), keyed by `key`, with the CHECKs `checks`. A keyed table has its delete
    /// marker last, as it has in its schema. The schema is the columns, nullable as `answer::schema` makes them.
    fn table(key: &[&str], columns: Vec<(Column, DataType)>, checks: &[(&str, &str)]) -> Table {
        let mut fields: Vec<Field> = columns.iter().map(|(c, t)| Field::new(c.name.as_str(), t.clone(), true)).collect();
        let mut cols: Vec<Column> = columns.into_iter().map(|(c, _)| c).collect();
        if !key.is_empty() {
            fields.push(Field::new("_deleted", DataType::Boolean, true));
            cols.push(plain("_deleted"));
        }
        let schema = Arc::new(Schema::new(fields));
        let held = |n: &str| cols.iter().find(|c| c.name == n).and_then(|c| c.held.as_deref());
        let typed = crate::column_types::typed(schema.clone(), held);
        Table {
            schema,
            typed,
            order: cols.iter().map(|c| c.name.clone()).collect(),
            columns: cols,
            key: key.iter().map(|k| k.to_string()).collect(),
            key_name: String::new(),
            key_checked: !key.is_empty(),
            unique: vec![],
            checks: checks.iter().map(|(n, c)| (n.to_string(), c.to_string())).collect(),
            expect: vec![],
            mapped: false,
            planned: Default::default(),
            planned_expect: Default::default(),
            links: vec![],
            filled: None,
            kept_for: None,
        }
    }

    /// A column of `name`, with no rules.
    fn plain(name: &str) -> Column {
        Column { name: name.into(), stored: name.into(), not_null: false, default: None, always: false, held: None, labels: None }
    }

    /// The keyed table of the fill and key tests: `id` (its key), `v` (BIGINT, DEFAULT 7), and the delete marker.
    fn keyed() -> Table {
        let id = Column { not_null: true, ..plain("id") };
        let v = Column { default: Some("7".into()), ..plain("v") };
        table(&["id"], vec![(id, DataType::Int64), (v, DataType::Int64)], &[])
    }

    /// The keyed table of the CHECK and NOT NULL tests: `id` (its key), `n` (CHECK (n >= 0)), `m` (NOT NULL), and the marker.
    fn guarded() -> Table {
        let id = Column { not_null: true, ..plain("id") };
        let m = Column { not_null: true, ..plain("m") };
        table(&["id"], vec![(id, DataType::Int64), (plain("n"), DataType::Int64), (m, DataType::Int64)], &[("n_nonneg", "n >= 0")])
    }

    /// The keyed table of the held-type tests: `id` (its key), `e` (an enum of happy and sad), `u` (a uuid), `s` (a varchar(3)),
    /// and the marker.
    fn typed_table() -> Table {
        let id = Column { not_null: true, ..plain("id") };
        let e = Column { labels: Some((Some("mood".into()), vec!["happy".into(), "sad".into()])), ..plain("e") };
        let u = Column { held: Some("uuid".into()), ..plain("u") };
        let s = Column { held: Some("varchar(3)".into()), ..plain("s") };
        table(&["id"], vec![(id, DataType::Int64), (e, DataType::Utf8), (u, DataType::Utf8), (s, DataType::Utf8)], &[])
    }

    /// A host whose DEFAULTs are their text: `values(expr, n, t)` is `n` copies of `expr`, cast to the column's type.
    struct Text(SessionContext);

    impl Host for Text {
        fn base(&self) -> &SessionContext { &self.0 }

        async fn values(&self, expr: &str, n: usize, t: &DataType) -> Result<ArrayRef> { fit::strict(&(Arc::new(StringArray::from(vec![expr; n])) as ArrayRef), t) }
    }

    fn host() -> Text { Text(SessionContext::new()) }

    fn ints(v: &[Option<i64>]) -> ArrayRef { Arc::new(Int64Array::from(v.to_vec())) }

    fn texts(v: &[Option<&str>]) -> ArrayRef { Arc::new(StringArray::from(v.to_vec())) }

    fn bools(v: &[bool]) -> ArrayRef { Arc::new(BooleanArray::from(v.to_vec())) }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch { RecordBatch::try_from_iter(columns).unwrap() }

    /// The values of the Int64 column `name` of `b`.
    fn column_ints(b: &RecordBatch, name: &str) -> Vec<Option<i64>> {
        b.column_by_name(name).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().iter().collect()
    }

    /// A check of `name` over `check`, doing `on`.
    fn rule(name: &str, check: &str, on: OnViolation) -> Expect { Expect { name: name.into(), check: check.into(), on, id: format!("id-{name}") } }

    /// A host with a parent table: `held` answers which of the values (the first column, Int64) the parent holds, a NULL
    /// as not held, and records what it was asked. It has no DEFAULTs.
    struct Parents {
        base: SessionContext,
        held: Vec<i64>,
        asked: std::sync::Mutex<Vec<Vec<Option<i64>>>>,
    }

    impl Host for Parents {
        fn base(&self) -> &SessionContext { &self.base }

        async fn values(&self, _expr: &str, _n: usize, _t: &DataType) -> Result<ArrayRef> { anyhow::bail!("no DEFAULTs in this test") }

        async fn held(&self, _parent: &str, _keys: &[String], values: RecordBatch) -> Result<BooleanArray> {
            let asked: Vec<Option<i64>> = values.column(0).as_any().downcast_ref::<Int64Array>().expect("Int64").iter().collect();
            let answer: BooleanArray = asked.iter().map(|v| v.map(|v| self.held.contains(&v))).collect();
            self.asked.lock().unwrap().push(asked);
            Ok(answer)
        }
    }

    fn parents(held: Vec<i64>) -> Parents { Parents { base: SessionContext::new(), held, asked: Default::default() } }

    /// `t (id, c)`, not keyed, with one FOREIGN KEY on `c` to `p (id)`, checked as `on` says.
    fn linked(on: OnViolation) -> Table {
        let mut t = table(&[], vec![(plain("id"), DataType::Int64), (plain("c"), DataType::Int64)], &[]);
        t.links = vec![Link { rule: rule("c_fk", "FOREIGN KEY (c) REFERENCES p(id)", on), columns: vec!["c".into()], parent: "p".into(), keys: vec!["id".into()], full: false, enforced: false, held: Default::default() }];
        t
    }

    /// The rows `id 1..5` with `c` 1, 2, 2, NULL, 9: against parents [1, 2], the 9 is the one no parent holds.
    fn child_rows() -> RecordBatch { batch(vec![("id", ints(&[Some(1), Some(2), Some(3), Some(4), Some(5)])), ("c", ints(&[Some(1), Some(2), Some(2), None, Some(9)]))]) }

    /// A batch as its text, for comparing batches (`RecordBatch` has no `PartialEq` to lean on here).
    fn pretty(b: &RecordBatch) -> String { datafusion::arrow::util::pretty::pretty_format_batches(&[b.clone()]).expect("a batch prints").to_string() }

    /// A FOREIGN KEY's findings: each rule with its count, in order.
    fn counted(found: &Expected) -> Vec<(String, i64)> { found.counts.iter().map(|(e, n)| (e.name.clone(), *n)).collect() }

    /// The rows of a FOREIGN KEY: Keep counts the one row no parent holds, and asks the parent once with the distinct values.
    #[tokio::test]
    async fn a_link_keeps_counts_drops_and_refuses() {
        let host = parents(vec![1, 2]);
        let (kept, found) = decided(&linked(OnViolation::Keep), "s.t", child_rows(), &host).await.unwrap();
        assert_eq!(kept.num_rows(), 5, "Keep leaves every row in");
        assert_eq!(counted(&found), [("c_fk".to_string(), 1)]);
        assert_eq!(*host.asked.lock().unwrap(), vec![vec![Some(1), Some(2), Some(9)]], "asked once, the distinct non-NULL values");

        let (kept, found) = decided(&linked(OnViolation::Drop), "s.t", child_rows(), &parents(vec![1, 2])).await.unwrap();
        assert_eq!(column_ints(&kept, "id"), vec![Some(1), Some(2), Some(3), Some(4)], "the row with 9 is left out");
        let (dropped, why) = found.dropped.as_ref().expect("a row left out");
        assert_eq!(column_ints(dropped, "id"), vec![Some(5)]);
        assert_eq!(why.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["c_fk"]);

        let err = decided(&linked(OnViolation::Fail), "s.t", child_rows(), &parents(vec![1, 2])).await.err().expect("refused");
        assert_eq!(crate::codes::of(&err), "23503");
        let message = err.to_string();
        assert!(message.contains("\"c_fk\"") && message.contains("Key (c)=(9)") && message.contains("\"p\""), "{message}");
    }

    /// A row marked deleted is neither asked nor counted, and a row a CHECK left out is never asked either.
    #[tokio::test]
    async fn a_link_skips_markers_and_rows_a_check_left_out() {
        let mut t = table(&["id"], vec![(plain("id"), DataType::Int64), (plain("c"), DataType::Int64)], &[]);
        t.links = linked(OnViolation::Keep).links;
        let host = parents(vec![1]);
        let marked = batch(vec![("id", ints(&[Some(1), Some(2)])), ("c", ints(&[Some(1), Some(9)])), ("_deleted", bools(&[false, true]))]);
        let (kept, found) = decided(&t, "s.t", marked, &host).await.unwrap();
        assert_eq!(kept.num_rows(), 2);
        assert!(found.counts.is_empty(), "the marked 9 is neither asked nor counted");
        assert_eq!(*host.asked.lock().unwrap(), vec![vec![Some(1)]]);

        t.expect = vec![rule("small", "c < 5", OnViolation::Drop)];
        let host = parents(vec![1]);
        let checked = batch(vec![("id", ints(&[Some(1), Some(2)])), ("c", ints(&[Some(1), Some(9)])), ("_deleted", bools(&[false, false]))]);
        let (kept, found) = decided(&t, "s.t", checked, &host).await.unwrap();
        assert_eq!(column_ints(&kept, "id"), vec![Some(1)], "the CHECK leaves the 9 out");
        assert_eq!(*host.asked.lock().unwrap(), vec![vec![Some(1)]], "and the link never asks for it");
        assert_eq!(found.dropped.as_ref().map(|(b, _)| column_ints(b, "id")), Some(vec![Some(2)]));
    }

    /// A self-reference takes its own batch first: a key a row of the batch holds is held without a probe, and only the
    /// others are asked.
    #[tokio::test]
    async fn a_self_link_takes_its_own_batch() {
        let mut t = table(&["id"], vec![(plain("id"), DataType::Int64), (plain("c"), DataType::Int64)], &[]);
        t.links = vec![Link { rule: rule("c_fk", "FOREIGN KEY (c) REFERENCES s.t(id)", OnViolation::Keep), columns: vec!["c".into()], parent: "s.t".into(), keys: vec!["id".into()], full: false, enforced: false, held: Default::default() }];
        let rows = batch(vec![("id", ints(&[Some(1), Some(2), Some(3)])), ("c", ints(&[None, Some(1), Some(4)])), ("_deleted", bools(&[false, false, false]))]);
        let host = parents(vec![]);
        let (kept, found) = decided(&t, "s.t", rows, &host).await.unwrap();
        assert_eq!(kept.num_rows(), 3);
        assert_eq!(*host.asked.lock().unwrap(), vec![vec![Some(4)]], "only 4 is asked: 1 is a key of this batch");
        assert_eq!(counted(&found), [("c_fk".to_string(), 1)]);
    }

    /// A host that is behind its leader: it reads as of `at`, and `caught_up` brings it one commit on (true when `then` is set).
    /// From `at` 6 it holds `then`'s keys, and before it `inner`'s.
    struct Late { inner: Parents, then: Option<Vec<i64>>, at: std::sync::atomic::AtomicU64 }

    impl Host for Late {
        fn base(&self) -> &SessionContext { &self.inner.base }

        fn reads_at(&self) -> u64 { self.at.load(std::sync::atomic::Ordering::SeqCst) }

        async fn caught_up(&self, _seen: u64) -> Result<bool> {
            match self.then {
                None => Ok(false),
                Some(_) => {
                    self.at.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(true)
                }
            }
        }

        async fn values(&self, _expr: &str, _n: usize, _t: &DataType) -> Result<ArrayRef> { anyhow::bail!("no DEFAULTs in this test") }

        async fn held(&self, _parent: &str, _keys: &[String], values: RecordBatch) -> Result<BooleanArray> {
            let asked: Vec<Option<i64>> = values.column(0).as_any().downcast_ref::<Int64Array>().expect("Int64").iter().collect();
            let have = match (self.reads_at() >= 6, &self.then) {
                (true, Some(then)) => then.clone(),
                _ => self.inner.held.clone(),
            };
            let answer: BooleanArray = asked.iter().map(|v| v.map(|v| have.contains(&v))).collect();
            self.inner.asked.lock().unwrap().push(asked);
            Ok(answer)
        }
    }

    fn late(held: Vec<i64>, then: Option<Vec<i64>>) -> Late { Late { inner: parents(held), then, at: std::sync::atomic::AtomicU64::new(5) } }

    /// A host whose links all wait for their transaction's COMMIT (`Host::waits`). Its parents hold nothing, and it counts how often they
    /// are asked.
    struct Waiting { base: SessionContext, asked: std::sync::Mutex<usize> }

    impl Host for Waiting {
        fn base(&self) -> &SessionContext { &self.base }

        async fn values(&self, _expr: &str, _n: usize, _t: &DataType) -> Result<ArrayRef> { anyhow::bail!("no DEFAULTs in this test") }

        async fn held(&self, _parent: &str, _keys: &[String], values: RecordBatch) -> Result<BooleanArray> {
            *self.asked.lock().unwrap() += 1;
            Ok(BooleanArray::from(vec![false; values.num_rows()]))
        }

        fn waits(&self, _name: &str, _link: &Link) -> bool { true }
    }

    /// A waiting key is not asked at the statement: the rows naming a missing parent are kept with no 23503, no parent is said to be
    /// read (`found.parents` is empty, so nothing is read as of a commit), and COMMIT looks at them instead (`links::again`).
    #[tokio::test]
    async fn a_waiting_link_is_neither_asked_nor_refused_at_the_statement() {
        let host = Waiting { base: SessionContext::new(), asked: Default::default() };
        let (kept, found) = decided(&enforced(OnViolation::Fail), "s.t", child_rows(), &host).await.unwrap();
        assert_eq!(kept.num_rows(), 5, "the 9 names no parent here, and is kept for COMMIT to look at");
        assert_eq!(*host.asked.lock().unwrap(), 0, "held is never asked");
        assert!(found.parents.is_empty(), "no parent is said to be read");
    }

    /// `t`'s FOREIGN KEY, enforced: its rows say as of which commit the parent was read.
    fn enforced(on: OnViolation) -> Table {
        let mut t = linked(on);
        t.links[0].enforced = true;
        t
    }

    /// Rows whose keys are `c` 1 and 2 (`child_rows` without the 9 and the NULL).
    fn held_rows() -> RecordBatch { batch(vec![("id", ints(&[Some(1), Some(2)])), ("c", ints(&[Some(1), Some(2)]))]) }

    /// An enforced FOREIGN KEY says as of which commit its parent was read, taken before the look; a key not held is asked once
    /// more where the host was behind its leader, and a key still not held is refused as before.
    #[tokio::test]
    async fn an_enforced_link_says_as_of_which_commit_its_parent_was_read() {
        let host = late(vec![1, 2], Some(vec![]));
        let (_, found) = decided(&enforced(OnViolation::Fail), "s.t", held_rows(), &host).await.unwrap();
        assert_eq!((found.parents.len(), found.parents.get("p")), (1, Some(&5)), "every key held: read as of 5");
        assert_eq!(host.inner.asked.lock().unwrap().len(), 1, "asked once");

        let host = parents(vec![1, 2]);
        let (_, found) = decided(&linked(OnViolation::Fail), "s.t", held_rows(), &host).await.unwrap();
        assert!(found.parents.is_empty(), "NOT ENFORCED: no parents");
        assert_eq!(host.asked.lock().unwrap().len(), 1, "asked once");

        let host = late(vec![], Some(vec![1, 2]));
        let (_, found) = decided(&enforced(OnViolation::Fail), "s.t", held_rows(), &host).await.unwrap();
        assert_eq!(found.parents.get("p"), Some(&6), "held only the second time: taken, as of 6");
        assert_eq!(*host.inner.asked.lock().unwrap(), vec![vec![Some(1), Some(2)], vec![Some(1), Some(2)]], "asked twice with the same keys");

        let host = late(vec![], Some(vec![]));
        let err = decided(&enforced(OnViolation::Fail), "s.t", held_rows(), &host).await.err().expect("refused");
        assert_eq!(crate::codes::of(&err), "23503");
        assert_eq!(host.inner.asked.lock().unwrap().len(), 2, "asked twice");

        let host = late(vec![], None);
        let err = decided(&enforced(OnViolation::Fail), "s.t", held_rows(), &host).await.err().expect("refused");
        assert_eq!(crate::codes::of(&err), "23503");
        assert_eq!(host.inner.asked.lock().unwrap().len(), 1, "asked once: a host that can't catch up says so at once");

        let nulls = batch(vec![("id", ints(&[Some(1)])), ("c", ints(&[None]))]);
        let (_, found) = decided(&enforced(OnViolation::Fail), "s.t", nulls, &parents(vec![])).await.unwrap();
        assert!(found.parents.is_empty(), "only NULL keys: no parents");
    }

    /// Read twice, a parent was read as of the earlier commit.
    #[test]
    fn expected_add_keeps_the_earlier_read() {
        let mut a = Expected { parents: [("p".to_string(), 7)].into(), ..Default::default() };
        a.add(Expected { parents: [("p".to_string(), 4), ("q".to_string(), 9)].into(), ..Default::default() }).unwrap();
        assert_eq!(a.parents.get("p"), Some(&4));
        assert_eq!(a.parents.get("q"), Some(&9));
        assert!(a.is_empty() && !a.nothing(), "parents are not findings, and are still something to keep");
    }

    /// A host of a write that spans batches (`Host::spans`), answering as `inner` does: a self-reference's rows are not checked
    /// here, but at the statement's end (`write::settled`).
    struct Spanning<H>(H);

    impl<H: Host> Host for Spanning<H> {
        fn base(&self) -> &SessionContext { self.0.base() }

        async fn values(&self, expr: &str, n: usize, t: &DataType) -> Result<ArrayRef> { self.0.values(expr, n, t).await }

        async fn held(&self, parent: &str, keys: &[String], values: RecordBatch) -> Result<BooleanArray> { self.0.held(parent, keys, values).await }

        fn spans(&self) -> bool { true }
    }

    /// A spanning write leaves a self-reference to `write::settled`: a child whose parent no row of its batch holds is neither
    /// asked for nor counted, nor refused, while a MATCH FULL link's part-NULL row is still judged in its batch.
    #[tokio::test]
    async fn a_spanning_write_leaves_a_self_reference_to_settle() {
        let mut t = linked(OnViolation::Fail);
        t.links[0].parent = "s.t".into();
        let host = Spanning(parents(vec![1, 2]));
        let (kept, found) = decided(&t, "s.t", child_rows(), &host).await.unwrap();
        assert_eq!(kept.num_rows(), 5, "the 9 is not refused here");
        assert!(found.counts.is_empty() && found.dropped.is_none(), "nor counted or left out");
        assert!(host.0.asked.lock().unwrap().is_empty(), "and no parent is asked");

        // (an enforced key's parent is asked once, of the files the write wrote, not a batch at a time: `links::files_met`)
        let mut t = linked(OnViolation::Fail);
        t.links[0].enforced = true;
        let host = Spanning(parents(vec![1, 2]));
        let (kept, found) = decided(&t, "s.t", child_rows(), &host).await.unwrap();
        assert_eq!(kept.num_rows(), 5, "an enforced key's 9 is not refused here either");
        assert!(host.0.asked.lock().unwrap().is_empty() && found.parents.is_empty(), "and its parent is not asked");

        let mut t = linked_pair(OnViolation::Keep, true);
        t.links[0].parent = "s.t".into();
        let host = Spanning(pairs(vec![(1, 1)]));
        let (kept, found) = decided(&t, "s.t", pair_rows(), &host).await.unwrap();
        assert_eq!(kept.num_rows(), 5);
        assert_eq!(counted(&found), [("ab_fk".to_string(), 2)], "rows 2 and 3 break MATCH FULL in their batch; 1 and 5 wait");
        let mut t = linked_pair(OnViolation::Fail, true);
        t.links[0].parent = "s.t".into();
        let e = decided(&t, "s.t", pair_rows(), &Spanning(pairs(vec![(1, 1)]))).await.err().expect("refused");
        assert!(e.to_string().contains("MATCH FULL does not allow mixing"), "{e}");
    }

    /// A link's rows are left out before the whole-table rules add up: the totals are those of the rows kept.
    #[cfg(feature = "lake")]
    #[tokio::test]
    async fn a_link_leaves_whole_totals_to_kept_rows() {
        let mut t = linked(OnViolation::Drop);
        t.expect = vec![rule("sum_c", "sum(c) < 100", OnViolation::Keep)];
        let rows = batch(vec![("id", ints(&[Some(1), Some(2), Some(3)])), ("c", ints(&[Some(1), Some(2), Some(90)]))]);
        let host = Parents { base: crate::defaults::base().clone(), held: vec![1, 2], asked: Default::default() };
        let (kept, found) = decided(&t, "s.t", rows, &host).await.unwrap();
        assert_eq!(column_ints(&kept, "id"), vec![Some(1), Some(2)]);
        let mut alone = t.clone();
        alone.links = vec![];
        let (_, plain_found) = decide(&alone, "s.t", kept, crate::defaults::base()).unwrap();
        let totals = |f: &Expected| f.wholes.iter().map(|(e, b)| (e.name.clone(), pretty(b))).collect::<Vec<_>>();
        assert!(!found.wholes.is_empty(), "the whole-table rule has totals");
        assert_eq!(totals(&found), totals(&plain_found), "the totals of the kept rows alone");
    }

    /// `t (id, a, b)`, not keyed, with one FOREIGN KEY `ab_fk` on (a, b) to `p (x, y)`, MATCH FULL or not, checked as `on` says.
    fn linked_pair(on: OnViolation, full: bool) -> Table {
        let mut t = table(&[], vec![(plain("id"), DataType::Int64), (plain("a"), DataType::Int64), (plain("b"), DataType::Int64)], &[]);
        let clause = format!("FOREIGN KEY (a, b) REFERENCES p(x, y){}", if full { " MATCH FULL" } else { "" });
        t.links = vec![Link { rule: rule("ab_fk", &clause, on), columns: vec!["a".into(), "b".into()], parent: "p".into(), keys: vec!["x".into(), "y".into()], full, enforced: false, held: Default::default() }];
        t
    }

    /// The rows `id 1..5` with (a, b) (1, 1), (1, NULL), (NULL, 2), (NULL, NULL), (9, 9).
    fn pair_rows() -> RecordBatch {
        batch(vec![("id", ints(&[Some(1), Some(2), Some(3), Some(4), Some(5)])), ("a", ints(&[Some(1), Some(1), None, None, Some(9)])), ("b", ints(&[Some(1), None, Some(2), None, Some(9)]))])
    }

    /// A parent `p (x, y)` holding `held` pairs: a link's probe is answered per pair (a pair with a NULL is not held), and
    /// what it was asked is recorded.
    struct Pairs {
        base: SessionContext,
        held: Vec<(i64, i64)>,
        asked: std::sync::Mutex<Vec<Vec<(Option<i64>, Option<i64>)>>>,
    }

    impl Host for Pairs {
        fn base(&self) -> &SessionContext { &self.base }

        async fn values(&self, _expr: &str, _n: usize, _t: &DataType) -> Result<ArrayRef> { anyhow::bail!("no DEFAULTs in this test") }

        async fn held(&self, _parent: &str, _keys: &[String], values: RecordBatch) -> Result<BooleanArray> {
            let x = values.column(0).as_any().downcast_ref::<Int64Array>().expect("Int64");
            let y = values.column(1).as_any().downcast_ref::<Int64Array>().expect("Int64");
            let asked: Vec<(Option<i64>, Option<i64>)> = x.iter().zip(y.iter()).collect();
            let answer: BooleanArray = asked.iter().map(|pair| match pair {
                (Some(a), Some(b)) => Some(self.held.contains(&(*a, *b))),
                _ => None,
            }).collect();
            self.asked.lock().unwrap().push(asked);
            Ok(answer)
        }
    }

    fn pairs(held: Vec<(i64, i64)>) -> Pairs { Pairs { base: SessionContext::new(), held, asked: Default::default() } }

    /// MATCH FULL: a live row whose key is part NULL breaks the link without a probe, and an all-NULL key passes.
    #[tokio::test]
    async fn a_full_link_breaks_a_key_part_null_and_passes_one_all_null() {
        let host = pairs(vec![(1, 1)]);
        let (kept, found) = decided(&linked_pair(OnViolation::Keep, true), "s.t", pair_rows(), &host).await.unwrap();
        assert_eq!(kept.num_rows(), 5, "Keep leaves every row in");
        assert_eq!(counted(&found), [("ab_fk".to_string(), 3)], "rows 2 and 3 break it, row 4 passes, row 5 is no parent's");
        assert_eq!(*host.asked.lock().unwrap(), vec![vec![(Some(1), Some(1)), (Some(9), Some(9))]], "asked only the whole keys");

        let (kept, found) = decided(&linked_pair(OnViolation::Drop, true), "s.t", pair_rows(), &pairs(vec![(1, 1)])).await.unwrap();
        assert_eq!(column_ints(&kept, "id"), vec![Some(1), Some(4)], "the rows with a key part NULL and the 9 are left out");
        let (dropped, why) = found.dropped.as_ref().expect("rows left out");
        assert_eq!(column_ints(dropped, "id"), vec![Some(2), Some(3), Some(5)]);
        assert_eq!(why.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["ab_fk", "ab_fk", "ab_fk"]);

        let host = pairs(vec![(1, 1)]);
        let err = decided(&linked_pair(OnViolation::Fail, true), "s.t", pair_rows(), &host).await.err().expect("refused");
        assert_eq!(crate::codes::of(&err), "23503");
        assert_eq!(
            crate::codes::words(&err),
            "insert or update on table \"t\" violates foreign key constraint \"ab_fk\": MATCH FULL does not allow mixing of null and nonnull key values."
        );
        assert!(host.asked.lock().unwrap().is_empty(), "refused before any probe");

        let err = decided(&linked_pair(OnViolation::Fail, true), "s.t", pair_rows().slice(3, 2), &pairs(vec![(1, 1)])).await.err().expect("refused");
        assert!(crate::codes::words(&err).contains("Key (a, b)=(9, 9) is not present in table \"p\""), "{}", crate::codes::words(&err));

        let (_, found) = decided(&linked_pair(OnViolation::Keep, false), "s.t", pair_rows(), &pairs(vec![(1, 1)])).await.unwrap();
        assert_eq!(counted(&found), [("ab_fk".to_string(), 1)], "MATCH SIMPLE: a row with a key part NULL passes");

        let mut keyed_t = table(&["id"], vec![(plain("id"), DataType::Int64), (plain("a"), DataType::Int64), (plain("b"), DataType::Int64)], &[]);
        keyed_t.links = linked_pair(OnViolation::Fail, true).links;
        let marked = batch(vec![("id", ints(&[Some(1)])), ("a", ints(&[Some(1)])), ("b", ints(&[None])), ("_deleted", bools(&[true]))]);
        let (_, found) = decided(&keyed_t, "s.t", marked, &pairs(vec![])).await.unwrap();
        assert!(found.counts.is_empty(), "a marked row (1, 1, NULL) passes and counts nothing");
    }

    /// A rule's reason is its check's condition as CHECK (…), or a link's clause as it is.
    #[test]
    fn a_rules_reason_is_a_checks_condition_or_a_links_clause() {
        assert_eq!(reason(&rule("p", "a > 0", OnViolation::Drop)), "CHECK (a > 0)");
        assert_eq!(reason(&rule("c_fk", "FOREIGN KEY (c) REFERENCES p(id) MATCH FULL", OnViolation::Keep)), "FOREIGN KEY (c) REFERENCES p(id) MATCH FULL");
    }

    /// A table with no links is decided as `decide` decides it, and asks no parent.
    #[tokio::test]
    async fn no_link_asks_nothing() {
        let mut t = keyed();
        t.expect = vec![rule("small", "v < 100", OnViolation::Keep)];
        let rows = batch(vec![("id", ints(&[Some(1), Some(2)])), ("v", ints(&[Some(500), Some(5)])), ("_deleted", bools(&[false, false]))]);
        let host = parents(vec![]);
        let (a, fa) = decided(&t, "s.t", rows.clone(), &host).await.unwrap();
        let (b, fb) = decide(&t, "s.t", rows, &SessionContext::new()).unwrap();
        assert!(host.asked.lock().unwrap().is_empty(), "no link, nothing asked");
        assert_eq!(pretty(&a), pretty(&b));
        assert_eq!(counted(&fa), counted(&fb));
        assert_eq!(counted(&fa), [("small".to_string(), 1)]);
    }

    /// Step 9 Q1: a table's EXPECT keeps its row and counts it, a CHECK … ON VIOLATION DROP ROW leaves it out (each row with the
    /// first check that did), NULL passes, a delete marker breaks none, and a write no row of which breaks one finds nothing.
    #[tokio::test]
    async fn a_tables_checks_keep_count_and_drop_rows_as_a_views_do() {
        let mut t = keyed();
        t.expect = vec![rule("small", "v < 100", OnViolation::Keep), rule("positive", "v > 0", OnViolation::Drop), rule("odd", "id % 2 = 1", OnViolation::Drop)];
        let t = Arc::new(t);
        let rows = batch(vec![("id", ints(&[Some(1), Some(2), Some(3), Some(5), Some(7)])), ("v", ints(&[Some(500), Some(5), Some(-1), None, Some(-2)])), ("_deleted", bools(&[false, false, false, false, true]))]);
        let out = shape(&t, "s.t", Rows::Whole(rows), How::Change, &host()).await.unwrap();
        assert_eq!(column_ints(out.rows(), "id"), vec![Some(1), Some(5), Some(7)], "2 is even, 3 not positive; NULL passes, and a marker breaks nothing");
        let found = out.expected();
        let counts: Vec<(&str, i64)> = found.counts.iter().map(|(e, n)| (e.name.as_str(), *n)).collect();
        assert_eq!(counts, [("small", 1), ("positive", 1), ("odd", 1)]);
        let (dropped, why) = found.dropped.as_ref().expect("rows left out");
        assert_eq!(column_ints(dropped, "id"), vec![Some(2), Some(3)]);
        assert_eq!(why.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["odd", "positive"], "each row with the first check that left it out");
        let clean = batch(vec![("id", ints(&[Some(9)])), ("v", ints(&[Some(1)])), ("_deleted", bools(&[false]))]);
        let out = shape(&t, "s.t", Rows::Whole(clean), How::Change, &host()).await.unwrap();
        assert!(out.expected().is_empty() && out.expected().dropped.is_none());
    }

    /// A view's FAIL check refuses the write as a CHECK does (23514), unless the rows are the view's filling: dropped then.
    #[test]
    fn a_fail_check_refuses_unless_filling() {
        let rows = batch(vec![("v", ints(&[Some(1), Some(-1)]))]);
        let rules = [rule("positive", "v > 0", OnViolation::Fail)];
        let err = expected(&rules, "s.v", rows.clone(), false, &SessionContext::new(), None).err().expect("refused");
        assert_eq!(crate::codes::of(&err), "23514");
        let (kept, found) = expected(&rules, "s.v", rows, true, &SessionContext::new(), None).unwrap();
        assert_eq!(column_ints(&kept, "v"), vec![Some(1)]);
        assert_eq!(found.counts.len(), 1);
    }

    #[test]
    fn the_marker_is_a_keyed_tables_delete_column() {
        let keyed = table(&["id"], vec![(plain("id"), DataType::Int64), (plain("v"), DataType::Int64)], &[]);
        assert!(keyed.marker("_deleted") && !keyed.marker("v"));
        assert_eq!(keyed.width(), 2, "the delete marker is left out, as by_position leaves it");
        assert!(keyed.column("v").is_some() && keyed.column("gone").is_none());
        let plain_table = table(&[], vec![(plain("id"), DataType::Int64)], &[]);
        assert!(!plain_table.marker("_deleted"), "a table with no key has no marker");
        assert_eq!(plain_table.width(), 1);
    }

    #[test]
    fn checked_is_an_enforced_unique() {
        assert!(!table(&["id"], vec![(plain("id"), DataType::Int64)], &[]).checked());
        let unique = Table { unique: vec![("a_key".into(), vec!["a".into()])], ..table(&[], vec![(plain("a"), DataType::Int64)], &[]) };
        assert!(unique.checked());
    }

    #[test]
    fn a_table_is_ruled_when_a_write_meets_a_rule() {
        assert!(!table(&[], vec![(plain("a"), DataType::Int64)], &[]).ruled());
        assert!(table(&[], vec![(plain("a"), DataType::Int64)], &[("a_pos", "a > 0")]).ruled(), "a CHECK");
        assert!(keyed().ruled(), "a key's column is NOT NULL");
        let held = Column { held: Some("jsonb".into()), ..plain("j") };
        assert!(table(&[], vec![(held, DataType::Utf8)], &[]).ruled(), "a held type");
        let labelled = Column { labels: Some((None, vec!["x".into()])), ..plain("e") };
        assert!(table(&[], vec![(labelled, DataType::Utf8)], &[]).ruled(), "an enum's labels");
    }

    #[test]
    fn a_table_fills_only_when_a_column_has_a_default() {
        assert!(keyed().fills());
        assert!(!guarded().fills());
    }

    #[test]
    fn left_out_names_the_defaults_a_write_leaves_out() {
        assert!(matches!(left_out(&guarded(), &["id".to_string()]), LeftOut::None), "no DEFAULT: nothing to fill");
        let t = keyed(); // (v's DEFAULT is 7)
        assert!(matches!(left_out(&t, &["id".to_string()]), LeftOut::Columns(c) if c == vec!["v".to_string()]), "left out: listed");
        assert!(matches!(left_out(&t, &["id".to_string(), "v".to_string()]), LeftOut::Columns(c) if c.is_empty()), "given: not listed");
    }

    #[test]
    fn rows_shaped_for_a_table_meet_the_same_table_or_an_equal_one() {
        let a = Arc::new(keyed());
        assert!(Table::same(&a, &a.clone()), "the same Arc");
        assert!(Table::same(&a, &Arc::new(keyed())), "an equal table, built apart");
        let mut null = keyed();
        null.columns.iter_mut().find(|c| c.name == "v").unwrap().not_null = true;
        let mut check = keyed();
        check.checks.push(("v_pos".into(), "v > 0".into()));
        for changed in [null, check] {
            assert!(!Table::same(&a, &Arc::new(changed)), "a NOT NULL or a CHECK added is a change");
        }
        let typed = Arc::new(typed_table());
        let mut label = typed_table();
        label.columns.iter_mut().find(|c| c.name == "e").unwrap().labels.as_mut().unwrap().1.push("ok".into());
        assert!(!Table::same(&typed, &Arc::new(label)), "a label added is a change");
    }

    #[tokio::test]
    async fn a_positional_row_one_value_too_wide_is_refused_as_42601() {
        let t = Arc::new(keyed());
        let rows = batch(vec![("a", ints(&[Some(1)])), ("b", ints(&[Some(2)])), ("c", ints(&[Some(3)]))]);
        let err = shape(&t, "s.t", Rows::Positional(rows), How::Insert, &host()).await.err().expect("too wide");
        assert_eq!(crate::codes::of(&err), "42601");
        assert!(crate::codes::words(&err).starts_with("INSERT has more expressions than target columns (3 given, the table has 2)"), "{}", crate::codes::words(&err));
    }

    #[tokio::test]
    async fn a_positional_row_that_leaves_its_last_column_out_takes_the_default() {
        let t = Arc::new(keyed());
        let rows = batch(vec![("id", ints(&[Some(1), Some(2)]))]);
        let out = shape(&t, "s.t", Rows::Positional(rows), How::Insert, &host()).await.unwrap();
        assert_eq!(column_ints(out.rows(), "v"), vec![Some(7), Some(7)]);
    }

    #[tokio::test]
    async fn a_named_row_takes_its_default_only_where_the_mask_says() {
        let t = Arc::new(keyed());
        let rows = batch(vec![("id", ints(&[Some(1), Some(2)])), ("v", ints(&[Some(5), None]))]);
        let masks = HashMap::from([("v".to_string(), BooleanArray::from(vec![false, true]))]);
        let out = shape(&t, "s.t", Rows::Named(rows.clone(), LeftOut::PerRow(masks)), How::Insert, &host()).await.unwrap();
        assert_eq!(column_ints(out.rows(), "v"), vec![Some(5), Some(7)]);
        let all = shape(&t, "s.t", Rows::Named(rows, LeftOut::Columns(vec!["v".into()])), How::Insert, &host()).await.unwrap();
        assert_eq!(column_ints(all.rows(), "v"), vec![Some(7), Some(7)]);
    }

    #[tokio::test]
    async fn a_label_the_enum_does_not_list_is_refused_as_22p02() {
        let t = Arc::new(typed_table());
        let rows = batch(vec![
            ("id", ints(&[Some(1)])),
            ("e", texts(&[Some("angry")])),
            ("u", texts(&[Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")])),
            ("s", texts(&[Some("abc")])),
            ("_deleted", bools(&[false])),
        ]);
        let err = shape(&t, "s.t", Rows::Whole(rows), How::Change, &host()).await.err().expect("a label not listed");
        assert_eq!(crate::codes::of(&err), "22P02");
        assert!(crate::codes::words(&err).starts_with("invalid input value for enum mood: \"angry\""), "{}", crate::codes::words(&err));
    }

    #[tokio::test]
    async fn a_uuid_and_a_varchar_are_refused_with_their_words() {
        let t = Arc::new(typed_table());
        let rows = |u: &str, s: &str| {
            batch(vec![("id", ints(&[Some(1)])), ("e", texts(&[Some("happy")])), ("u", texts(&[Some(u)])), ("s", texts(&[Some(s)])), ("_deleted", bools(&[false]))])
        };
        let err = shape(&t, "s.t", Rows::Whole(rows("nope", "abc")), How::Change, &host()).await.err().expect("not a uuid");
        assert_eq!(crate::codes::of(&err), "22P02");
        assert_eq!(crate::codes::words(&err), "invalid input syntax for type uuid: \"nope\" (column u holds uuids)");
        let long = rows("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "abcd");
        let err = shape(&t, "s.t", Rows::Whole(long), How::Change, &host()).await.err().expect("too long");
        assert_eq!(crate::codes::of(&err), "22001");
        assert_eq!(crate::codes::words(&err), "value too long for type character varying(3) (column s: a value of 4 characters)");
    }

    #[tokio::test]
    async fn a_check_and_a_not_null_are_refused_and_a_deleted_row_passes_them() {
        let t = Arc::new(guarded());
        let rows = |n: Option<i64>, m: Option<i64>, deleted: bool| {
            batch(vec![("id", ints(&[Some(1)])), ("n", ints(&[n])), ("m", ints(&[m])), ("_deleted", bools(&[deleted]))])
        };
        let err = shape(&t, "s.t", Rows::Whole(rows(Some(-1), Some(5), false)), How::Change, &host()).await.err().expect("a CHECK");
        assert_eq!(crate::codes::of(&err), "23514");
        assert_eq!(crate::codes::words(&err), "new row for relation \"t\" violates check constraint \"n_nonneg\": CHECK (n >= 0)");
        let err = shape(&t, "s.t", Rows::Whole(rows(Some(1), None, false)), How::Change, &host()).await.err().expect("NOT NULL");
        assert_eq!(crate::codes::of(&err), "23502");
        assert_eq!(crate::codes::words(&err), "s.t.m is NOT NULL, and a row gives it no value");
        shape(&t, "s.t", Rows::Whole(rows(Some(-1), None, true)), How::Change, &host()).await.unwrap();
    }

    #[tokio::test]
    async fn a_not_null_is_refused_before_a_check_a_row_breaks_both_as_postgres_refuses_it() {
        let t = Arc::new(guarded());
        let rows = batch(vec![("id", ints(&[Some(1)])), ("n", ints(&[Some(-1)])), ("m", ints(&[None])), ("_deleted", bools(&[false]))]);
        let err = shape(&t, "s.t", Rows::Whole(rows), How::Change, &host()).await.err().expect("a CHECK and a NOT NULL");
        assert_eq!(crate::codes::of(&err), "23502");
        assert_eq!(crate::codes::words(&err), "s.t.m is NOT NULL, and a row gives it no value");
    }

    #[test]
    fn two_failing_checks_name_the_first_by_name_not_the_first_defined() {
        let t = table(&[], vec![(plain("a"), DataType::Int64), (plain("b"), DataType::Int64)], &[("zz", "a > 0"), ("aa", "b > 0")]);
        let rows = batch(vec![("a", ints(&[Some(-1)])), ("b", ints(&[Some(-1)]))]);
        let err = checks(&t, "s.t", &rows, true, &SessionContext::new()).err().expect("two CHECKs");
        assert_eq!(crate::codes::of(&err), "23514");
        assert_eq!(crate::codes::words(&err), "new row for relation \"t\" violates check constraint \"aa\": CHECK (b > 0)");
    }

    #[test]
    fn a_tables_checks_are_planned_once_and_one_whose_answer_changes_at_every_write() {
        let t = table(&[], vec![(plain("a"), DataType::Int64), (plain("b"), DataType::Int64)], &[("a_pos", "a > 0"), ("b_small", "random() >= 0 AND b < 1000")]);
        let base = SessionContext::new();
        let row = |a: i64, b: i64| batch(vec![("a", ints(&[Some(a)])), ("b", ints(&[Some(b)]))]);
        checks(&t, "s.t", &row(1, 1), true, &base).unwrap();
        let made = &t.planned.0.get().expect("planned at the first write").1;
        assert!(made[0].is_some(), "a > 0 holds for every later row");
        assert!(made[1].is_none(), "random() changes: planned at each write");
        let err = checks(&t, "s.t", &row(-1, 1), true, &base).err().expect("the kept plan refuses");
        assert_eq!(crate::codes::words(&err), "new row for relation \"t\" violates check constraint \"a_pos\": CHECK (a > 0)");
        let err = checks(&t, "s.t", &row(1, i64::MAX), true, &SessionContext::new()).err().expect("another session plans its own");
        assert!(crate::codes::words(&err).contains("\"b_small\""), "{}", crate::codes::words(&err));
        assert!(t.clone().planned.0.get().is_none(), "a clone plans its own: its checks may change");
    }

    #[test]
    fn a_check_calling_now_reads_the_time_of_the_write() {
        let t = table(&[], vec![(plain("b"), DataType::Int64)], &[("b_past", "b < extract(epoch from now())")]);
        let row = |b: i64| batch(vec![("b", ints(&[Some(b)]))]);
        checks(&t, "s.t", &row(1), true, &SessionContext::new()).unwrap();
        let err = checks(&t, "s.t", &row(i64::MAX / 2), true, &SessionContext::new()).err().expect("a time to come breaks it");
        assert_eq!(crate::codes::of(&err), "23514");
    }

    #[tokio::test]
    async fn a_commit_asks_again_only_the_checks_whose_answer_cant_change() {
        let t = table(&[], vec![(plain("a"), DataType::Int64), (plain("b"), DataType::Int64)], &[("a_pos", "a > 0"), ("b_past", "b < extract(epoch from now())")]);
        let row = |a: i64, b: i64| batch(vec![("a", ints(&[Some(a)])), ("b", ints(&[Some(b)]))]);
        let base = SessionContext::new();
        assert!(checks(&t, "s.t", &row(1, i64::MAX / 2), true, &base).is_err(), "a statement asks now()'s CHECK");
        committing(async { checks(&t, "s.t", &row(1, i64::MAX / 2), true, &base) }).await.expect("a commit doesn't ask it again");
        let err = committing(async { checks(&t, "s.t", &row(-1, 1), true, &base) }).await.err().expect("a commit asks a CHECK whose answer is the same");
        assert!(crate::codes::words(&err).contains("\"a_pos\""), "{}", crate::codes::words(&err));
    }

    #[tokio::test]
    async fn two_rows_of_one_key_are_refused_for_an_insert_and_taken_for_a_load() {
        let t = Arc::new(keyed());
        let rows = || batch(vec![("id", ints(&[Some(1), Some(1)])), ("v", ints(&[Some(1), Some(2)])), ("_deleted", bools(&[false, false]))]);
        let err = shape(&t, "s.t", Rows::Named(rows(), LeftOut::None), How::Insert, &host()).await.err().expect("a key twice");
        assert_eq!(crate::codes::of(&err), "23505");
        assert_eq!(crate::codes::words(&err), "duplicate key value violates unique constraint \"t_pkey\": Key (id)=(1) already exists");
        shape(&t, "s.t", Rows::Named(rows(), LeftOut::None), How::Load, &host()).await.unwrap();
    }

    #[tokio::test]
    async fn whole_rows_that_break_nothing_come_back_with_the_same_arrays() {
        let t = Arc::new(keyed());
        let rows = batch(vec![("id", ints(&[Some(1), Some(2)])), ("v", ints(&[Some(3), None])), ("_deleted", bools(&[false, false]))]);
        let before: Vec<ArrayRef> = rows.columns().to_vec();
        let out = shape(&t, "s.t", Rows::Whole(rows), How::Change, &host()).await.unwrap();
        for (i, a) in before.iter().enumerate() {
            assert!(Arc::ptr_eq(a, out.rows().column(i)), "column {i} was copied");
        }
    }

    #[test]
    fn a_jsonb_check_compares_by_value_as_the_table_does() {
        let doc = Column { held: Some("jsonb".into()), ..plain("doc") };
        let t = table(&[], vec![(doc, DataType::Utf8)], &[("doc_big", "(doc -> 'n') > '9'")]); // (as CREATE TABLE stores it)
        let base = crate::defaults::base(); // (a node's own, which knows `->` and a jsonb's order)
        let row = |v: &str| batch(vec![("doc", Arc::new(StringArray::from(vec![Some(v)])) as ArrayRef)]);
        checks(&t, "s.t", &row(r#"{"n": 10}"#), true, base).unwrap();
        let err = checks(&t, "s.t", &row(r#"{"n": 8}"#), true, base).err().expect("8 is not over 9");
        assert_eq!(crate::codes::of(&err), "23514");
    }

    #[test]
    fn checks_over_stored_names_name_a_renamed_column_by_its_sql_name() {
        let renamed = Column { stored: "c1".into(), not_null: true, ..plain("n") };
        let t = Table { mapped: true, ..table(&[], vec![(renamed, DataType::Int64)], &[("n_nonneg", "n >= 0")]) };
        let base = SessionContext::new();
        let stored = |v: Vec<Option<i64>>| batch(vec![("c1", ints(&v))]);
        let err = checks(&t, "s.t", &stored(vec![Some(-1)]), false, &base).err().expect("the CHECK");
        assert_eq!(crate::codes::words(&err), "new row for relation \"t\" violates check constraint \"n_nonneg\": CHECK (n >= 0)");
        let err = checks(&t, "s.t", &stored(vec![None]), false, &base).err().expect("NOT NULL");
        assert_eq!(crate::codes::of(&err), "23502");
        assert_eq!(crate::codes::words(&err), "s.t.n is NOT NULL, and a row gives it no value");
    }

    #[cfg(feature = "lake")]
    #[test]
    fn a_marker_is_written_as_held_and_the_rows_beside_it_are_as_shaped() {
        let j = Column { held: Some("jsonb".into()), ..plain("j") };
        let t = Arc::new(table(&["id"], vec![(plain("id"), DataType::Int64), (j, DataType::Utf8)], &[]));
        let rows = batch(vec![("id", ints(&[Some(1)])), ("j", texts(&[Some(r#"{"a": 1, "b": 2}"#)])), ("_deleted", bools(&[false]))]);
        // (a row written before 6abfd77: its jsonb text is not the form jsonb writes)
        let gone = batch(vec![("id", ints(&[Some(2)])), ("j", texts(&[Some(r#"{"b":2,"a":1}"#)])), ("_deleted", bools(&[true]))]);
        let out = with_markers(&t, vec![rows], vec![gone], Expected::default()).unwrap();
        assert!(Arc::ptr_eq(out.table(), &t), "the rows are shaped for the table they went in with");
        assert_eq!(out.rows().num_rows(), 2);
        let j = out.rows().column_by_name("j").unwrap().as_string::<i32>();
        assert_eq!(j.iter().collect::<Vec<_>>(), vec![Some(r#"{"a": 1, "b": 2}"#), Some(r#"{"a": 1, "b": 2}"#)]);
        let deleted = out.rows().column_by_name("_deleted").unwrap().as_boolean();
        assert_eq!(deleted.iter().collect::<Vec<_>>(), vec![Some(false), Some(true)]);
    }

    /// A marked row takes its key away, so no table a FOREIGN KEY names takes one in: the rows that name the key are what a
    /// DELETE looks for, and a marker would hide them. A table with no key of its own says nothing of who names it, and an
    /// unmarked or NULL marker is a row that stays.
    #[test]
    fn a_marked_row_goes_into_no_table_a_key_names() {
        let named = Table { kept_for: Some("k".into()), ..keyed() };
        let rows = |marks: ArrayRef| batch(vec![("id", ints(&[Some(1)])), ("v", ints(&[Some(2)])), ("_deleted", marks)]);
        let err = checked(&named, "s.t", rows(bools(&[true])), true, &SessionContext::new()).err().expect("a marked row into a named table");
        assert_eq!(crate::codes::of(&err), "0A000", "{err:#}");
        checked(&named, "s.t", rows(bools(&[false])), true, &SessionContext::new()).unwrap();
        let null: ArrayRef = Arc::new(datafusion::arrow::array::BooleanArray::from(vec![None::<bool>]));
        checked(&named, "s.t", rows(null), true, &SessionContext::new()).unwrap();
        checked(&keyed(), "s.t", rows(bools(&[true])), true, &SessionContext::new()).unwrap();
    }

    #[cfg(feature = "lake")]
    #[test]
    fn a_marker_holding_what_jsonb_refuses_is_refused_as_a_row_is() {
        let j = Column { held: Some("jsonb".into()), ..plain("j") };
        let t = Arc::new(table(&["id"], vec![(plain("id"), DataType::Int64), (j, DataType::Utf8)], &[]));
        let gone = batch(vec![("id", ints(&[Some(2)])), ("j", texts(&[Some(r#"{"a":"#)])), ("_deleted", bools(&[true]))]);
        let err = with_markers(&t, vec![], vec![gone], Expected::default()).err().expect("a marker's jsonb that is not JSON");
        assert_eq!(crate::codes::of(&err), "22P02");
        assert!(crate::codes::words(&err).contains("(column j holds jsonb)"), "{}", crate::codes::words(&err));
    }

    /// M1: a check given no name is named as Postgres names one, from the one column its condition reads (none when it reads
    /// two), `check` or `expect`, numbered past the names taken.
    #[test]
    fn a_check_is_named_as_postgres_names_one() {
        let none = |_: &str| false;
        assert_eq!(check_name("orders", "amount > 0", OnViolation::Fail, &none), "orders_amount_check");
        assert_eq!(check_name("orders", "amount > 0", OnViolation::Drop, &none), "orders_amount_check");
        assert_eq!(check_name("orders", "o.buyer IS NOT NULL", OnViolation::Keep, &none), "orders_buyer_expect");
        assert_eq!(check_name("orders", "amount > paid", OnViolation::Fail, &none), "orders_check");
        assert_eq!(check_name("orders", "amount > 0 AND amount < 10", OnViolation::Fail, &none), "orders_amount_check", "one column, read twice");
        let taken = |n: &str| ["orders_amount_check", "orders_amount_check1"].contains(&n);
        assert_eq!(check_name("orders", "amount < 9", OnViolation::Fail, &taken), "orders_amount_check2");
    }

    /// A check holds of one row: an aggregate is refused as Postgres refuses it (42803), a subquery too (0A000), each
    /// naming the piece that brings it.
    #[test]
    fn a_check_over_more_than_its_row_is_refused_with_postgres_codes() {
        let code = |c: &str| not_a_row_rule(c, "check constraint").map(|e| crate::codes::of(&e).to_string());
        assert_eq!(code("sum(amount) > 0").as_deref(), Some("42803"));
        assert_eq!(code("amount > (SELECT max(amount) FROM t)").as_deref(), Some("0A000"));
        assert_eq!(code("id IN (SELECT id FROM t)").as_deref(), Some("0A000"));
        assert_eq!(code("EXISTS (SELECT 1)").as_deref(), Some("0A000"));
        assert_eq!(code("amount > 0 AND lower(code) <> 'x'"), None);
        assert_eq!(code("owner = current_user").as_deref(), Some("0A000"));
        assert_eq!(code("owner <> 'current_user' AND \"session_user\" > 0"), None);
        // (an ALTER COLUMN … TYPE's USING is refused in Postgres's words for a transform expression)
        let using = |c: &str| not_a_row_rule(c, "transform expression").map(|e| (crate::codes::of(&e).to_string(), crate::codes::words(&e)));
        assert_eq!(using("(SELECT 5)").map(|e| e.0), Some("0A000".into()));
        assert_eq!(using("sum(a)").map(|e| e.0), Some("42803".into()));
        assert_eq!(using("row_number() OVER ()").map(|e| e.0), Some("42P20".into()));
        assert_eq!(using("generate_series(1, 2)").map(|e| e.0), Some("0A000".into()));
        assert_eq!(using("(SELECT 5)").map(|e| e.1).as_deref(), Some("cannot use subquery in transform expression"));
        assert_eq!(using("a + 1"), None);
        assert_eq!(using("coalesce(a, session_user)"), None);
        assert!(crate::codes::words(&not_a_row_rule("count(*) > 1", "check constraint").expect("refused")).contains("goes in EXPECT"));
    }
}
