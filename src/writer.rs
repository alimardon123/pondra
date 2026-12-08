//! The write path (design v2.1 §"The write path"; step 9, `l3/write-path-prep.md`). A door that takes rows opens a
//! [`Writer`] on its table and gives it the rows a batch at a time. The steps and their order are kept here, not at the
//! doors: the caller's rights first, then the columns a batch leaves out, the casts and the checks (`rules::shape`),
//! then the log. A door reads its own wire (COPY's text, Kafka's records, Flight's batches) and nothing else; HTTP's
//! `/append` body, an Arrow stream or NDJSON, is read by the table's columns, so the writer reads it (`Writer::read_sent`).
//! COPY, Kafka, Flight's DoPut and HTTP's `/append` write through it, and each load leaves its line in the audit log
//! ([`Load`]). So do SQL's writes of rows worked out on this node: an INSERT's (`write::run_listed`), and a keyed
//! table's INSERT, UPDATE, DELETE and one-key upsert, whose rows are shaped by one and, outside a transaction, queued by
//! it (`txn`). A bulk write's rows go the other way, as files the leader records ([`Writer::stage`]): an INSERT … SELECT
//! and `/insert` into a table there is. A transaction's COMMIT and an append table's changes follow
//! (l3/step9-piece2-plan.md).

use crate::app::App;
use crate::auth::Principal;
use crate::log::{Ack, Src};
use crate::rules::{How, Rows, Shaped};
use crate::store::TableMeta;
use anyhow::Result;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The step that refused a write. Each door says each in its own words: Kafka a bad record or the topic's
/// authorization, Flight an invalid argument or permission denied.
pub enum Refused {
    /// Not the caller's to write ([`may`]).
    Rights(anyhow::Error),
    /// No such table, or its rules don't make.
    Table(anyhow::Error),
    /// Rows the table can't take: a value its column can't hold, NOT NULL, a CHECK.
    Rows(anyhow::Error),
    /// The log's: a read-only node, a frozen lake, a write the leader refused.
    Log(anyhow::Error),
}

impl From<Refused> for anyhow::Error {
    fn from(r: Refused) -> Self {
        match r {
            Refused::Rights(e) | Refused::Table(e) | Refused::Rows(e) | Refused::Log(e) => e,
        }
    }
}

/// May `who` write rows into `table` (as the catalog names it)? What a row door asks: before it reads a row against the
/// table's columns, and again for each batch, so a grant taken back stops a load at its next batch. INSERT
/// (`rights::may`: a token that writes, or a user with the grant, and never a system table; under a filter on the rows it
/// may insert, each batch's rows meet it, `Writer::shape`) and, with the table's entry, what its rows change
/// (`rights::changing`): UPDATE for a keyed table (its rows replace their keys'), and DELETE when `deletes` (rows marked
/// `_deleted`, or a COPY that names that column). `who` None is the request being served's.
pub fn may(who: Option<&Principal>, table: &str, meta: Option<&TableMeta>, deletes: bool) -> Result<()> {
    load(meta, deletes).try_for_each(|action| crate::rights::may_via(who, action, crate::rights::Object::Table(table), crate::rights::Via::Writer))
}

/// May `who` (None: the request being served's) commit another engine's files to `table`: an Iceberg engine's commit
/// through the REST catalog (ADR-029), whose rows go in as the engine wrote them, unread. INSERT, as a door that hands over
/// files asks it (`Ask::Files`, `Via::Door`), so a filter on the rows its caller may insert refuses it.
#[cfg(feature = "doors")]
pub fn may_commit(who: Option<&Principal>, table: &str) -> Result<()> { Ask::Files.asked(who, table, None, false) }

/// May `who` make `table` for its rows, or drop it to make it again (ADBC's ingest, modes create and replace): DEFINE on it
/// (`rights::may`). A door that makes the table a load goes into asks it before it reads a row (`define_for_load`,
/// `drop_for_load`).
#[cfg(feature = "doors")]
pub fn may_define(who: &Principal, table: &str) -> Result<()> { Ok(crate::rights::may(who, crate::rights::Action::Define, crate::rights::Object::Table(table))?) }

/// Drops `table` as `who`, on this node (`write::on_node`), for a load that replaces it (ADBC's ingest, mode replace),
/// once `may_define` said yes.
#[cfg(feature = "doors")]
pub async fn drop_for_load(app: &App, who: &Principal, table: &str) -> Result<()> {
    let drop = crate::write::parse(&format!("DROP TABLE {}", crate::text::sql_name(table))).ok_or_else(|| crate::codes::coded("XX000", "DROP TABLE"))?;
    crate::write::on_node(app, drop, None, who).await?;
    Ok(())
}

/// Makes `table` for a load from the columns of its first batch (ADBC's ingest, modes create and create_append), once
/// `may_define` said yes: each column under its name, of its Arrow type as the lake records one (`answer::type_name`:
/// strings as Utf8, times in µs).
#[cfg(feature = "doors")]
pub async fn define_for_load(app: &App, table: &str, schema: &datafusion::arrow::datatypes::Schema) -> Result<()> {
    let columns: Vec<(String, String)> = schema.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    crate::write::define(app, table, &serde_json::json!(columns).to_string()).await?;
    Ok(())
}

/// A table's name as a row door is sent it (`/append`'s, a DoPut's, COPY FROM STDIN's), placed by its caller's search
/// path as SQL's names are (`path::table`): an agent's `t` is its branch's. What the door opens its writer on.
#[cfg(feature = "doors")]
pub async fn place(lake: &crate::store::Lake, name: &str) -> Result<String> { crate::path::table(lake, name).await }

/// The first seq a door's producer sends (`/append`'s, a DoPut's): batches count from 1, as the log keeps them (0 is
/// "nothing yet", and its batch would be taken for a retry: `log::SEQ_FROM_1`). No producer (""): any. Refused 22023.
#[cfg(feature = "doors")]
pub fn first_seq(producer: &str, first: u64) -> Result<()> {
    match !producer.is_empty() && first == 0 {
        true => Err(crate::codes::coded("22023", crate::log::SEQ_FROM_1)),
        false => Ok(()),
    }
}

/// A door's rows taken for `who` (`work`: `/append`'s, `/insert`'s), as the audit log keeps them: one line when it ends, the
/// INSERT it stands for (`audit::rows`, S23), through `door` into `table` as it was sent, with the words its caller was told
/// of its error (`told`), and whether it was told that a table it holds no privilege on isn't there (`rights::noting`).
#[cfg(feature = "doors")]
pub async fn audited<T, E>(app: &App, who: &Principal, door: &str, table: &str, told: impl FnOnce(&E) -> String, work: impl Future<Output = Result<T, E>>) -> Result<T, E> {
    let start = crate::clock::Instant::now();
    let (out, unseen) = crate::rights::noting(work).await;
    crate::audit::rows(app, who, door, table, out.as_ref().err().map(told), unseen, start.elapsed());
    out
}

/// A table made, or its definition sent again, from its JSON (`write::TableSpec`): HTTP's `POST /tables/{name}`, which a
/// follower's `write::define` sends its leader too, under the lock that serialises table rewrites. A hidden table is
/// Pondra's own: a replace's staged table is made here by the node its statement runs on, a follower too
/// (`replace::replacing_with`), under the name its job gives it (`sys::staged`), and by no other. A caller that isn't the
/// cluster's own (`cluster` false: a user's sign-in) is refused a protected database's table (`protect::check_table`),
/// since it may add columns to one.
#[cfg(feature = "doors")]
pub async fn define_table(app: &App, name: &str, body: &str, cluster: bool) -> Result<serde_json::Value> {
    let staged = crate::sys::staged_for(name).is_some_and(|t| serde_json::from_str::<serde_json::Value>(body).ok().and_then(|s| s["made_by"].as_str().map(|job| crate::sys::staged(t, job) == name)).unwrap_or(false));
    if crate::sys::hidden(name) && !staged {
        anyhow::bail!("{name} is written by Pondra alone");
    }
    if !cluster {
        crate::protect::check_table(&app.lake, name).await?; // (it may add columns to a project's table)
    }
    let _guard = app.lock.lock().await;
    crate::write::create_table(&app.lake, name, body).await
}

/// What a load asks (`may`), in order: INSERT, then with the table's entry what its rows change (`rights::changing`).
fn load(meta: Option<&TableMeta>, deletes: bool) -> impl Iterator<Item = crate::rights::Action> {
    let keyed = meta.map(|m| !m.key.is_empty());
    std::iter::once(crate::rights::Action::Insert).chain(keyed.into_iter().flat_map(move |k| crate::rights::changing(k, deletes)))
}

/// One load at a row door that takes rows, not a statement (a DoPut's stream, a produce's partition; a COPY FROM STDIN is
/// a statement, `audit::Held`), as the audit log keeps it: one line when it ends, the INSERT it stands for (`audit::rows`,
/// as `/append`'s), in its caller's name, with the first error it met. A load dropped before it ended (its client went
/// away) ends as failed.
pub struct Load {
    app: App,
    who: Principal, // (whose load it is: its audit line's)
    door: &'static str,
    table: String,
    start: crate::clock::Instant,
    end: Option<Option<String>>,
}

impl Load {
    /// A load into `table` through `door`, by `who` (None: the caller in scope).
    pub fn new(app: &App, who: Principal, door: &'static str, table: &str) -> Load {
        Load { app: app.clone(), who, door, table: table.to_string(), start: crate::clock::Instant::now(), end: None }
    }

    /// It ended: well, or with `error`. The first end counts.
    pub fn end(&mut self, error: Option<String>) {
        self.end.get_or_insert(error);
    }

    /// A load refused before it began: its line now.
    pub fn refused(app: &App, who: Principal, door: &'static str, table: &str, error: &anyhow::Error) {
        Load::new(app, who, door, table).end(Some(error.to_string()));
    }
}

impl Drop for Load {
    fn drop(&mut self) {
        let error = self.end.take().unwrap_or_else(|| Some("the client went away before the load ended".into()));
        crate::audit::rows(&self.app, &self.who, self.door, &self.table, error, false, self.start.elapsed());
    }
}

/// A batch on its way into the log: its ack, to wait for (COPY, `/append`) or to read in order (Kafka and Flight
/// pipeline theirs, and send a batch again when the one after it overtook it: `Log::sent_again`), with what it was.
pub struct Queued {
    pub ack: Pin<Box<dyn Future<Output = Result<Ack>> + Send>>,
    pub src: Src,
    pub rows: Shaped,
}

/// What a writer asks of its caller's rights on its table.
pub enum Ask {
    /// A row door's load (COPY, Kafka's produce, Flight's DoPut, `/append`): what `may` asks, before the first batch and
    /// again for each (so a grant taken back stops a load at its next batch), with `deletes` or a batch's rows marked
    /// `_deleted` asking DELETE.
    Load { deletes: bool },
    /// SQL's own write: its statement's actions (`rights::asks`), as `rights::may_run` asks them: it reads the rows it
    /// changes through its writer's filters on them (`change.rs`), so those filters don't refuse it.
    Sql(Vec<crate::rights::Action>),
    /// A door that hands over a query whose rows are written as files (`/insert`, `Writer::stage`): INSERT, as a door asks
    /// it (`Via::Door`), so a filter on the rows its caller may insert refuses it: its rows aren't held one by one.
    Files,
}

impl Ask {
    /// Asked of `who` (None: the request being served's) for `table` (as the catalog names it), with its entry once read;
    /// `marked`: the batch marks a row `_deleted`.
    fn asked(&self, who: Option<&Principal>, table: &str, meta: Option<&TableMeta>, marked: bool) -> Result<()> {
        match self {
            Ask::Load { deletes } => may(who, table, meta, *deletes || marked),
            // (a replace's rows go into the table it stages, which no statement names (`sys::hidden`): its statement was asked
            // at its door, as CREATE OR REPLACE TABLE, and its rows are asked for nothing more, as before the Writer)
            Ask::Sql(_) if crate::sys::staged_for(table).is_some() => Ok(()),
            Ask::Sql(actions) => actions.iter().try_for_each(|a| crate::rights::may_via(who, *a, crate::rights::Object::Table(table), crate::rights::Via::Sql)),
            Ask::Files => crate::rights::may_via(who, crate::rights::Action::Insert, crate::rights::Object::Table(table), crate::rights::Via::Door),
        }
    }

    /// What it asks of a table with this entry (`asked`'s actions), for another database's named grants (`users::named_there`).
    fn actions(&self, meta: &TableMeta, marked: bool) -> Vec<crate::rights::Action> {
        match self {
            Ask::Load { deletes } => load(Some(meta), *deletes || marked).collect(),
            Ask::Sql(actions) => actions.clone(),
            Ask::Files => vec![crate::rights::Action::Insert],
        }
    }
}

/// Another database's table: a grant here filtering the rows of what a batch asks (`actions`) refuses it, since its rows are
/// written there, where the filter isn't checked (`write::filtered_there`), but for INSERT's on an agent's own branch's table,
/// its grant here (`Scope::own`), which `shape` checks.
fn unfiltered_there(scope: &crate::rights::Scope, table: &str, actions: &[crate::rights::Action]) -> Result<(), Refused> {
    let name = crate::auth::catalog_name(table);
    let own = scope.own(&name).is_some();
    match actions.iter().filter_map(|a| a.privilege()).any(|p| !(own && p == crate::rights::Privilege::Insert) && scope.rows_named(&p, &name).is_some()) {
        true => Err(Refused::Rights(crate::write::filtered_there(table))),
        false => Ok(()),
    }
}

/// A writer's caller: `who`, or the request being served's (this file's one read of it: `tools/scope_check.py`).
fn caller(who: Option<&Principal>) -> Option<std::borrow::Cow<'_, Principal>> {
    who.map(std::borrow::Cow::Borrowed).or_else(|| crate::auth::current().map(std::borrow::Cow::Owned))
}

/// A write into one table, opened by one caller.
pub struct Writer {
    app: App,
    who: Option<Principal>,
    table: String,
    /// Another database's table (an agent's branch, step 6 piece 6d-2): that database, and the table's name there. None:
    /// this database's.
    there: Option<(Arc<crate::store::Lake>, String)>,
    meta: Arc<TableMeta>,
    rules: Arc<crate::rules::Table>,
    how: How,
    ask: Ask,
}

impl Writer {
    /// `table` for `who`, written as `how` says. The caller's rights come first, so a caller without them learns
    /// nothing of the table, not even whether it is there. Then its entry (a follower catches up first: `table_meta`),
    /// then the rights the entry asks for (UPDATE, for a keyed table).
    ///
    /// Another database's table, named in full (a door places its name by the session's path, `path::table`: an agent's
    /// `t` is its branch's), is written there, through its own leader (`queue`), when that database opens to the caller
    /// (`users::across`: its own branch to an agent) and no grant here filters the rows it asks for (`unfiltered_there`).
    pub async fn open(app: &App, who: Option<Principal>, table: &str, how: How, ask: Ask) -> Result<Writer, Refused> {
        let name = crate::auth::catalog_name(table);
        ask.asked(who.as_ref(), &name, None, false).map_err(Refused::Rights)?;
        let (other, local) = crate::ddl::resolve(&app.lake, table).await.map_err(Refused::Table)?;
        let Some(other) = other else {
            let meta = app.lake.table_meta(table).await.map_err(Refused::Table)?;
            let rules = meta.rules().map_err(Refused::Table)?;
            return Self::with(app, who, table, meta, rules, how, ask);
        };
        let scope = caller(who.as_ref()).map_or_else(crate::rights::Scope::nothing, |p| p.scope.clone());
        let ns = table.split('.').next().unwrap_or_default();
        crate::users::across(&app.lake, &other, ns, &scope).await.map_err(Refused::Rights)?;
        let meta = other.table_meta(&local).await.map_err(Refused::Table)?;
        let actions = ask.actions(&meta, false);
        crate::users::named_there(ns, &local, &actions, &scope).map_err(Refused::Rights)?; // (as SQL's: `users::across_write`)
        unfiltered_there(&scope, table, &actions)?;
        let rules = meta.rules().map_err(Refused::Table)?;
        let mut w = Self::with(app, who, table, meta, rules, how, ask)?;
        w.there = Some((other, local));
        Ok(w)
    }

    /// The same, for a caller that has read the table's entry itself (Kafka once for a topic's partitions, SQL's statement).
    pub fn with(app: &App, who: Option<Principal>, table: &str, meta: Arc<TableMeta>, rules: Arc<crate::rules::Table>, how: How, ask: Ask) -> Result<Writer, Refused> {
        ask.asked(who.as_ref(), &crate::auth::catalog_name(table), Some(&meta), false).map_err(Refused::Rights)?;
        Ok(Writer { app: app.clone(), who, table: table.to_string(), there: None, meta, rules, how, ask })
    }

    /// `open`, for a row door's load (Flight's DoPut, `/append`): its rows by name (`How::Load`), and a load's rights
    /// (`Ask::Load`: DELETE asked of a batch that marks a row `_deleted`).
    #[cfg(feature = "doors")]
    pub async fn open_load(app: &App, who: Option<Principal>, table: &str) -> Result<Writer, Refused> { Self::open(app, who, table, How::Load, Ask::Load { deletes: false }).await }

    /// `open`, for a door that hands over a query whose rows are written as files (`/insert`, `stage`): its rows by name
    /// (`How::Load`), and a door's INSERT (`Ask::Files`).
    #[cfg(feature = "doors")]
    pub async fn open_files(app: &App, who: Option<Principal>, table: &str) -> Result<Writer, Refused> { Self::open(app, who, table, How::Load, Ask::Files).await }

    /// The table's entry, for a door that reads its wire against it (Kafka's and JSON's rows without a key).
    pub fn meta(&self) -> &Arc<TableMeta> { &self.meta }

    /// The table's rules: its columns under SQL's names (ADR-022), for a door's decoding.
    pub fn rules(&self) -> &Arc<crate::rules::Table> { &self.rules }

    /// The lake the table is in and its name there: another database's by its own name (an agent's branch's), else this one's.
    fn placed(&self) -> (&crate::store::Lake, &str) {
        match &self.there {
            Some((other, local)) => (&**other, local.as_str()),
            None => (&*self.app.lake, self.table.as_str()),
        }
    }

    /// One batch: `shape`, then `queue`.
    pub async fn put(&self, rows: Rows, src: Src) -> Result<Queued, Refused> {
        let shaped = self.shape(rows).await?;
        self.queue(shaped, src).await
    }

    /// A batch a door was sent (`/append`'s body), read as the table's rows: an Arrow IPC stream (`arrow`), its columns by
    /// name, cast to the table's types (pandas, Polars and Arrow differ in string types), or NDJSON (integers round as SQL
    /// writes them: invariant 293); and the columns it leaves out, which take their DEFAULT, or are null (as in JSON), e.g.
    /// `_deleted`, or one added since: an Arrow batch's by its columns (`rules().left_out`), a JSON row's key by row. Rows
    /// that can't be read as the table's are the sender's: 22P02, never the node's 500. What `put_sent` takes.
    #[cfg(feature = "doors")]
    pub fn read_sent(&self, body: &[u8], arrow: bool) -> Result<(datafusion::arrow::record_batch::RecordBatch, crate::rules::LeftOut)> {
        let schema = self.rules.schema.clone(); // (rows come under SQL's names; the log keeps stored ones: ADR-022)
        let read = || -> Result<_> {
            Ok(if arrow {
                let ipc = datafusion::arrow::ipc::reader::StreamReader::try_new(body, None)?;
                let given: Vec<String> = ipc.schema().fields().iter().map(|f| f.name().clone()).collect();
                let ipc = ipc.collect::<Result<Vec<_>, _>>()?;
                (ipc.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?, Some(given))
            } else {
                (vec![crate::json_rows::from_json(body, &schema)?], None)
            })
        };
        let (batches, given) = read().map_err(|e| crate::codes::coded("22P02", format!("the rows can't be read as {}'s: {}", self.table, crate::codes::said(&e))))?;
        let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
        let left_out = match given {
            Some(given) => self.rules.left_out(&given),
            None if self.rules.fills() => crate::rules::LeftOut::PerRow(crate::rules::absent_keys(&self.meta, body)?), // (a JSON row without the key)
            None => crate::rules::LeftOut::None,
        };
        Ok((batch, left_out))
    }

    /// `put`, for a batch a door was sent (Flight's DoPut, `/append`): its columns by name, those it leaves out
    /// (`left_out`, as `rules().left_out` finds them) taking their DEFAULT, as seq `seq` of its client's producer (none:
    /// ""), after `prev`: a door's producer, whose mark is the table's (`log::Src::door`).
    #[cfg(feature = "doors")]
    pub async fn put_sent(&self, batch: datafusion::arrow::record_batch::RecordBatch, left_out: crate::rules::LeftOut, producer: String, seq: u64, prev: Option<u64>) -> Result<Queued, Refused> {
        self.put(Rows::Named(batch, left_out), Src { producer, seq, prev, door: true }).await
    }

    /// One batch shaped for the table. First `rules::shape`: the columns it leaves out take their DEFAULT, the rest are
    /// cast to the table's types, and its checks run. Then a load's rights again, now that it is known whether any row is
    /// marked `_deleted`, and each row it inserts against the caller's filter on the rows it may insert (`write::held`):
    /// not a change's new versions (`How::Change`), whose rows the caller's filters read before it changed them, and whose
    /// inserted rows (a MERGE's, an upsert's) were checked as it proposed them (`change::proposed_rows`). A caller that
    /// sees the rows before they go (RETURNING) or checks them against others' (a key's lock) has them here.
    pub async fn shape(&self, rows: Rows) -> Result<Shaped, Refused> {
        // (its DEFAULTs run as its caller, so an identity's or a default's `nextval` moves its sequence for whoever may move
        // it, `seq::may_move`: a door that holds its caller in hand, not in scope, as Postgres's COPY between its messages
        // does, has it here)
        // (another database's table: its DEFAULTs' and identities' sequences are that database's, by the table's name there)
        let (lake, table) = self.placed();
        let node = crate::defaults::Node::new(lake);
        let shape = crate::rules::shape(&self.rules, table, rows, self.how, &node);
        let shaped = match &self.who {
            Some(who) => crate::auth::WHO.scope(who.clone(), shape).await,
            None => shape.await,
        }
        .map_err(Refused::Rows)?;
        let name = crate::auth::catalog_name(&self.table);
        if let Ask::Load { .. } = self.ask {
            let marked = shaped.rows().column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<datafusion::arrow::array::BooleanArray>()).is_some_and(|d| d.true_count() > 0);
            self.ask.asked(self.who.as_ref(), &name, Some(&self.meta), marked).map_err(Refused::Rights)?;
            if let (Some((_, local)), true) = (&self.there, marked) {
                // (another database's table: DELETE named there too, as `open` asked the rest)
                let (who, nothing) = (caller(self.who.as_ref()), crate::rights::Scope::nothing());
                let ns = self.table.split('.').next().unwrap_or_default();
                let (scope, actions) = (who.as_ref().map_or(&nothing, |p| &p.scope), self.ask.actions(&self.meta, true));
                crate::users::named_there(ns, local, &actions, scope).map_err(Refused::Rights)?;
                unfiltered_there(scope, &self.table, &actions)?;
            }
        }
        // (the caller's, or the request's being served: a door's COPY between its messages holds its caller in hand)
        if let (Some(who), false) = (caller(self.who.as_ref()), matches!(self.how, How::Change)) {
            let checked = who.scope.own(&name).unwrap_or(name); // (its branch's table: its grants here, `Scope::own`)
            crate::write::held(&self.app.lake, &checked, shaped.rows(), &who.scope).await.map_err(Refused::Rights)?;
        }
        Ok(shaped)
    }

    /// Rows `shape` made, into the log's queue, with the rows their checks' findings make (`views::table_checked`), which
    /// commit with them.
    pub async fn queue(&self, shaped: Shaped, src: Src) -> Result<Queued, Refused> {
        let shaped = match shaped.expected().is_empty() {
            true => shaped,
            false => {
                let derived = crate::views::table_checked(&self.meta, self.placed().1, &src.producer, shaped.expected()).map_err(Refused::Rows)?; // (another database's: by its own name there, as SQL's write names it)
                shaped.with_derived(derived)
            }
        };
        if let Some((other, table)) = &self.there {
            // (another database's: through its leader's log, answered once in, so its ack is ready)
            let placed = crate::log::placed_for(&self.table); // (a COPY's without a column list: by the order of the columns there)
            let ack = crate::write::flush_there(other, table, &self.meta, shaped.rows().clone(), src.clone(), placed, shaped.derived().to_vec()).await.map_err(Refused::Log)?;
            return Ok(Queued { ack: Box::pin(std::future::ready(Ok(ack))), src, rows: shaped });
        }
        let log = self.app.log().map_err(Refused::Log)?;
        let ack = log.queue_shaped(self.table.clone(), src.clone(), shaped.clone()).await.map_err(Refused::Log)?;
        Ok(Queued { ack: Box::pin(ack), src, rows: shaped })
    }

    /// A bulk write's end, beside `queue`: `query` runs here in `ctx`, each batch is shaped as a load's (`write::write_rows`,
    /// `rules::shape`) and written as Parquet into the table's folder, for the leader to record with `job`
    /// (`App::record_files`). None: `job` was recorded already. Out of memory, it runs once more, frugally
    /// (`write::write_files`). `stamp`: the rows' commit number and time, as `write::stamp` reserves them. Its rights were
    /// asked as it opened: a door's (`Ask::Files`) refuse a caller under a filter on the rows it may insert, and SQL's
    /// statement comes here only when no such filter holds (`write::on_node_as`).
    pub async fn stage(&self, ctx: &datafusion::prelude::SessionContext, query: &str, job: &str, stamp: Option<crate::log::Reserved>) -> Result<Option<crate::write::Files>, Refused> {
        if self.there.is_some() {
            return Err(Refused::Table(crate::codes::coded("0A000", format!("{}: another database's table takes a door's rows a batch at a time (`/append`, COPY, DoPut), or SQL's INSERT … SELECT", self.table))));
        }
        // (its DEFAULTs' `nextval` moves sequences as its caller, as `shape`'s do)
        let write = crate::write::write_files(&self.app.lake, ctx, &self.table, query, job, stamp);
        match &self.who {
            Some(who) => crate::auth::WHO.scope(who.clone(), write).await,
            None => write.await,
        }
        .map_err(Refused::Rows)
    }
}
