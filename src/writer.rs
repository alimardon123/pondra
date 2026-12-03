//! The write path (design v2.1 §"The write path"; step 9, `l3/write-path-prep.md`). A door that takes rows opens a
//! [`Writer`] on its table and gives it the rows a batch at a time. The steps and their order are kept here, not at the
//! doors: the caller's rights first, then the columns a batch leaves out, the casts and the checks (`rules::shape`),
//! then the log. A door reads its own wire (COPY's text, Kafka's records, Flight's and HTTP's batches) and nothing else.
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
    use crate::rights::{Action, Object, Via};
    let ask = |action| crate::rights::may_via(who, action, Object::Table(table), Via::Writer);
    ask(Action::Insert)?;
    let Some(meta) = meta else { return Ok(()) };
    crate::rights::changing(!meta.key.is_empty(), deletes).try_for_each(ask)
}

/// One load at a row door (a COPY FROM STDIN, a DoPut's stream, a produce's partition), as the audit log keeps it: one
/// line when it ends, the INSERT it stands for (`audit::rows`, as `/append`'s), in its caller's name, with the first
/// error it met. A load dropped before it ended (its client went away) ends as failed.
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
}

/// A write into one table, opened by one caller.
pub struct Writer {
    app: App,
    who: Option<Principal>,
    table: String,
    meta: Arc<TableMeta>,
    rules: Arc<crate::rules::Table>,
    how: How,
    ask: Ask,
}

impl Writer {
    /// `table` for `who`, written as `how` says. The caller's rights come first, so a caller without them learns
    /// nothing of the table, not even whether it is there. Then its entry (a follower catches up first: `table_meta`),
    /// then the rights the entry asks for (UPDATE, for a keyed table).
    pub async fn open(app: &App, who: Option<Principal>, table: &str, how: How, ask: Ask) -> Result<Writer, Refused> {
        ask.asked(who.as_ref(), &crate::auth::catalog_name(table), None, false).map_err(Refused::Rights)?;
        let meta = app.lake.table_meta(table).await.map_err(Refused::Table)?;
        let rules = meta.rules().map_err(Refused::Table)?;
        Self::with(app, who, table, meta, rules, how, ask)
    }

    /// The same, for a caller that has read the table's entry itself (Kafka once for a topic's partitions, SQL's statement).
    pub fn with(app: &App, who: Option<Principal>, table: &str, meta: Arc<TableMeta>, rules: Arc<crate::rules::Table>, how: How, ask: Ask) -> Result<Writer, Refused> {
        ask.asked(who.as_ref(), &crate::auth::catalog_name(table), Some(&meta), false).map_err(Refused::Rights)?;
        Ok(Writer { app: app.clone(), who, table: table.to_string(), meta, rules, how, ask })
    }

    /// The table's entry, for a door that reads its wire against it (Kafka's and JSON's rows without a key).
    pub fn meta(&self) -> &Arc<TableMeta> { &self.meta }

    /// The table's rules: its columns under SQL's names (ADR-022), for a door's decoding.
    pub fn rules(&self) -> &Arc<crate::rules::Table> { &self.rules }

    /// One batch: `shape`, then `queue`.
    pub async fn put(&self, rows: Rows, src: Src) -> Result<Queued, Refused> {
        let shaped = self.shape(rows).await?;
        self.queue(shaped, src).await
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
        let node = crate::defaults::Node::new(&self.app.lake);
        let shape = crate::rules::shape(&self.rules, &self.table, rows, self.how, &node);
        let shaped = match &self.who {
            Some(who) => crate::auth::WHO.scope(who.clone(), shape).await,
            None => shape.await,
        }
        .map_err(Refused::Rows)?;
        let name = crate::auth::catalog_name(&self.table);
        if let Ask::Load { .. } = self.ask {
            let marked = shaped.rows().column_by_name("_deleted").and_then(|c| c.as_any().downcast_ref::<datafusion::arrow::array::BooleanArray>()).is_some_and(|d| d.true_count() > 0);
            self.ask.asked(self.who.as_ref(), &name, Some(&self.meta), marked).map_err(Refused::Rights)?;
        }
        // (the caller's, or the request's being served: a door's COPY between its messages holds its caller in hand)
        let current;
        let who = match &self.who {
            Some(who) => Some(who),
            None => {
                current = crate::auth::current();
                current.as_ref()
            }
        };
        if let (Some(who), false) = (who, matches!(self.how, How::Change)) {
            crate::write::held(&self.app.lake, &name, shaped.rows(), &who.scope).await.map_err(Refused::Rights)?;
        }
        Ok(shaped)
    }

    /// Rows `shape` made, into the log's queue.
    pub async fn queue(&self, shaped: Shaped, src: Src) -> Result<Queued, Refused> {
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
        // (its DEFAULTs' `nextval` moves sequences as its caller, as `shape`'s do)
        let write = crate::write::write_files(&self.app.lake, ctx, &self.table, query, job, stamp);
        match &self.who {
            Some(who) => crate::auth::WHO.scope(who.clone(), write).await,
            None => write.await,
        }
        .map_err(Refused::Rows)
    }
}
