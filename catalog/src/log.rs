//! Ingest. Every node batches the appends it receives; the leader only puts them in order.
//!
//! * The batcher (every node): each flush window, every producer's batch becomes one Arrow IPC
//!   stream (ZSTD) at a byte range of one buffer, followed by the rows the inline views derive
//!   from them. Up to 64 KB travels inside the commit request; a bigger buffer is written to
//!   object storage by this node itself, so the data path grows with the number of nodes.
//! * The sequencer (the leader): skips retried batches (each producer's last seq: exactly-once),
//!   numbers every flush as a log segment and commits them all, with the producers' seqs, in ONE
//!   catalog write. Producers are acked only after that.
use pondra_base::sorts::Sorts;
use crate::calls;
use crate::lake_lock::Answer;
use crate::store::*;
use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use futures::future::Either;
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::ipc::writer::{write_message, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use datafusion::arrow::ipc::{reader::{StreamDecoder, StreamReader}, root_as_message, CompressionType, MessageHeader};
use datafusion::arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use crate::clock::Instant;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// Small flushes ride inside the commit; big ones (high volume) are objects. While acks count followers' copies
/// (`Kept::copies`) up to 1 MB rides inside: an object write first would cost the latency they save. `PONDRA_INLINE_KB`
/// given is the line whatever the acks.
fn inline_bytes(lake: &Lake) -> usize {
    static GIVEN: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
    let given = *GIVEN.get_or_init(|| crate::env::parse::<usize>("PONDRA_INLINE_KB").map(|kb| kb << 10));
    given.unwrap_or(if lake.log.copies() > 1 { 1 << 20 } else { 64 << 10 })
}
const FLUSHES_IN_FLIGHT: usize = 4; // per node: object-store latency overlaps instead of adding up
const COMMITS_IN_FLIGHT: usize = 4; // leader: catalog writes not yet committed

/// A hook in the log's commits (designs/redesign/redesign.md, step 5 piece 6): a feature that keeps rows of its own in step
/// with the rows the log takes registers one, and the log calls it without knowing whose it is. `views` registers a
/// view's rows, derived as its sources' are packed and refused by its expectations.
#[derive(Clone, Copy)]
pub struct CommitHook {
    pub name: &'static str,
    /// The rows it adds to a flush, from the rows the flush carries by table (`new`) and each batch's producer (`by`), and what
    /// it made them by (`MadeBy`).
    pub derive: for<'a> fn(&'a Lake, &'a BTreeMap<String, Vec<RecordBatch>>, &'a BTreeMap<String, Vec<String>>) -> futures::future::BoxFuture<'a, Result<(Vec<(String, RecordBatch)>, MadeBy)>>,
    /// Whether an error from `derive` refuses the rows it was given: a producer's write packed with others then fails
    /// alone, and the others go again without it.
    pub refused: fn(&anyhow::Error) -> bool,
    /// As a commit starts, numbered `next`: what this commit's flushes owe it (`Owes`), the records it puts with them, and the
    /// changes to records it keeps in part (`Catalog::write_with`).
    pub commit: for<'a> fn(&'a Lake, u64) -> futures::future::BoxFuture<'a, Result<(Arc<dyn Owes>, Vec<(String, Vec<u8>)>, Vec<(String, Change<'static>)>)>>,
    /// A leader starts on the lake: what the hook remembered of it is let go.
    pub led: fn(&Lake),
}

/// What one commit's flushes owe a hook: a flush packed before the hook changed (a view made or dropped since) goes
/// back to be packed again.
pub trait Owes: Send + Sync {
    /// The tables the hook derives rows for from `table`'s: a flush with rows for `table` must carry theirs.
    fn owed(&self, table: &str) -> &[String];
    /// Whether the hook derives rows for `table`: a flush's derived rows are each for one a hook derives.
    fn derives(&self, table: &str) -> bool;
    /// The id of what the hook derives rows for under `name` (a view's), which no other has, nor one made again under the name:
    /// rows made by another go back to be packed again (`commit`, 0).
    fn id(&self, name: &str) -> Option<&str>;
    /// The tables the rows it derives for `table` read besides the flush's own (a GROUP BY view's joins and the rows taken
    /// back from them, M18b2), and the table they follow: a flush packed before one of those was written goes back to be
    /// packed again (`commit`, 0).
    fn joins(&self, _table: &str) -> Option<(&str, &[String])> { None }
    /// The table by whose marks the rows it derives for `table` were judged (the windows a view keeps once: a row for one that is
    /// cut is late): a flush packed before one of its marks moved goes back too.
    fn marked(&self, _table: &str) -> Option<&str> { None }
}

/// The registry's commit hooks, in the order their extensions add them.
#[derive(Default)]
pub struct CommitHooks(Vec<CommitHook>);

impl crate::registry::Section for CommitHooks {
    const NAME: &'static str = "commit hooks";
    fn check(&self, _: &crate::registry::Registry) -> std::result::Result<(), String> {
        match self.0.iter().enumerate().find(|(i, h)| self.0[..*i].iter().any(|o| o.name == h.name)) {
            Some((_, h)) => Err(format!("{} twice", h.name)),
            None => Ok(()),
        }
    }
}

impl CommitHooks {
    pub fn add(&mut self, hook: CommitHook) {
        self.0.push(hook);
    }
}

/// This build's commit hooks (none in a build without an extension that adds one).
pub fn hooks() -> &'static [CommitHook] {
    crate::registry::get().find::<CommitHooks>().map_or(&[], |h| &h.0)
}

/// What a flush's rows were derived by: every view its rows feed, also one they gave no row, by its name and id (`Owes::id`).
pub type MadeBy = Vec<(String, String)>;

/// Every hook's rows for a flush carrying `new` (by `by`), and what made them, in hook order.
async fn derived(lake: &Lake, new: &BTreeMap<String, Vec<RecordBatch>>, by: &BTreeMap<String, Vec<String>>) -> Result<(Vec<(String, RecordBatch)>, MadeBy)> {
    let (mut out, mut made_by) = (vec![], vec![]);
    for h in hooks() {
        let (rows, views) = (h.derive)(lake, new, by).await?;
        out.extend(rows);
        made_by.extend(views);
    }
    Ok((out, made_by))
}

/// Whether a hook refuses the rows behind `e`.
fn refused(e: &anyhow::Error) -> bool {
    hooks().iter().any(|h| (h.refused)(e))
}

/// What a write's node worked its rows out by, which the table's leader holds against the table as it is then (`routed`).
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct WorkedBy {
    /// The ids of the rules it checked them against (`TableMeta::rule_ids`), None from a node from before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<Vec<String>>,
    /// An INSERT without a column list: the order it put their values by (`placed_for`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<u64>,
    /// As `Part::parents`: as of which commit each parent of its enforced keys was read (wire only).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parents: BTreeMap<String, u64>,
}

/// What the engine does to a door's rows on their way into the log, whichever door they came by (redesign step 16): the
/// engine registers both (`engine::ENGINE`), and the log calls them without knowing the rules.
#[derive(Default)]
pub struct Checks {
    /// Rows as the table (its rules, its name) holds them, checked: NOT NULL, CHECK, a held type in its own form (`rules::logged`).
    pub rows: Option<fn(&crate::table_record::Table, &str, RecordBatch) -> Result<RecordBatch>>,
    /// A write the leader checks (`routed`), queued there (`constraints::routed`), with the table's entry the log read for it.
    pub routed: Option<fn(Arc<Lake>, Arc<TableMeta>, String, Src, RecordBatch, Vec<(String, RecordBatch)>, WorkedBy) -> Result<futures::future::BoxFuture<'static, Result<Ack>>>>,
    /// Whether an owner of row locks this leader keeps is appending to a table now (`locks::lands`), asked of a part's `Part::locked`. Its
    /// locks last from then until `landed` says otherwise.
    pub lands: Option<fn(&Lake, &str, &str) -> bool>,
    /// These owners' rows are in the log, or never will be (`locks::landed`).
    pub landed: Option<fn(&Lake, &[String])>,
}

impl crate::registry::Section for Checks {
    const NAME: &'static str = "log checks";
}

/// The engine's checks (`Checks`), or why there are none: a registry without the engine.
fn checks<F>(which: fn(&Checks) -> Option<F>) -> Result<F> {
    crate::registry::get().find::<Checks>().and_then(which).context("this build has no engine to check a write's rows with")
}

/// Who made rows: the principal's name, the door it came in by ("pg", "http", "flight", "kafka", …; "task", "job" or
/// "view" for the process's own work, whose `user` is "pondra"), and the id of the statement that wrote them
/// (`pondra.history`'s), when there was one (redesign W1). Filled once, by whoever holds the principal; the leader only
/// copies it into the segment. "node" is the node's own work and the program's (`Principal::author`), as "task" is a task's.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq, Hash, Debug)]
pub struct By {
    pub user: String,
    pub door: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement: Option<String>,
}

/// The keys a keyed write looked up, as of commit `at` (`txn::insert_as`, `txn::appended`). A write whose rows came after that
/// is looked up again before it lands (`Ack::met`). `unlocked`: no key lock held them, as over `LOCK_MAX` rows, so any
/// rows of the table after `at` count against them. `alone`: the write was met before, so its leader looks the keys up and
/// lands it itself (`constraints::landed_alone`), without the lake's lock and without a second run of its query. `uniques`: the
/// UNIQUEs its table had as it was worked out (`TableMeta::uniques`), where it gives none of them, nor the key, a value: a change
/// of rows under their locks that leaves nothing to look for (invariant 664). 0: not said.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Looked {
    pub at: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unlocked: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub alone: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub uniques: u64,
}

/// Who sent a batch: its producer and sequence number (and, optionally, the seq it expects to
/// follow: a compare-and-swap that streaming tasks use).
#[derive(Serialize, Deserialize, Clone)]
pub struct Src {
    pub producer: String,
    pub seq: u64,
    pub prev: Option<u64>,
    /// A door's producer, named by its client (`/append`, Flight's DoPut): its mark is the table's (`mark_name`). A node
    /// from before sends none, and its producers' marks are the lake's, as they were.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub door: bool,
    /// The table its rows were made for, as `TableMeta::whose` names it: the leader takes them only into it, and only while it
    /// has had its name all along, not into another table that took the name since (`Ack::gone`): a streaming task's run across
    /// its target's RENAME and a CREATE under the old name (audit 12-09 M3). None: whichever table has the name, as before (a node from before, a
    /// door, a table made before 12-01).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub for_table: Option<String>,
    /// Who made its rows (`By`). None: not said (a node from before, or a writer that doesn't say yet). An older leader
    /// drops it unread: its rows then name no one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<By>,
    /// The keys its rows were looked up for (`Looked`). None: not looked up here, as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<Looked>,
}

/// How a producer's batch stands to its mark, the last of its batches that is in (`Src::stands`).
#[derive(Debug, PartialEq)]
pub enum Stands {
    /// It is in already: sent again.
    In,
    /// The batch it says goes before it (`Src::prev`) isn't the last one in.
    Early,
    /// It goes in, and the mark is this then.
    Next(u64),
}

impl Src {
    /// Does the table with the name now (`meta`) take these rows: the one they were made for (`for_table`), or whichever it is?
    pub fn takes(&self, meta: &TableMeta) -> bool { self.for_table.is_none() || self.for_table == meta.whose() }

    /// Do its rows give the UNIQUEs that the table (`meta`) has now no value (`Looked::uniques`)?
    fn keeps_uniques(&self, meta: &TableMeta) -> bool { self.keys.is_some_and(|k| k.uniques != 0 && k.uniques == meta.uniques()) }

    /// How this batch stands to its producer's mark, `last`.
    ///
    /// A mark only goes up, and a Kafka producer's numbers go round: 31 bits, 0 again after 2,147,483,647 records. So
    /// they are read as the ones nearest the mark. (Read as they came, every batch past that was one already in: a producer
    /// that ran for weeks was told its records were in, and they were not.)
    pub fn stands(&self, last: u64) -> Stands {
        let kafka = !self.door && self.producer.starts_with("kafka:"); // (`kafka::queue` names it; a client's own name is a `door`'s)
        let round = match self.prev {
            Some(prev) if kafka => (last + (1 << 30)).saturating_sub(prev) >> 31 << 31,
            _ => 0,
        };
        match self.seq + round {
            mark if mark <= last => Stands::In,
            _ if self.prev.is_some_and(|prev| prev + round != last) => Stands::Early,
            mark => Stands::Next(mark),
        }
    }
}

/// The name a producer's mark is kept under (`p/{name}`), on the leader, with the table its batch goes to as the leader has
/// it. A door's producer (`Src::door`) has one per table it writes, as that table was made (`TableMeta::marks`): its
/// sequence starts over in another table, and in a table dropped and made again under the name, where its batches were
/// taken for retries of the old table's and lost (12-01 GCP benchmark). A table made before keeps its producers' marks
/// the lake's, by their name alone, so a batch sent again across an upgrade is still the duplicate it was. Every other
/// producer's name is its own already (`job:…`, `emit:…`, `kafka:{id}:{table}`, …).
pub fn mark_name<'a>(src: &'a Src, meta: &TableMeta) -> std::borrow::Cow<'a, str> {
    match (src.door, &meta.marks) {
        (true, Some(marks)) => format!("@{marks}/{}", src.producer).into(),
        _ => src.producer.as_str().into(),
    }
}

/// A new table's own name for its producers' marks (`TableMeta::marks`, `mark_name`).
pub fn new_marks() -> String { uuid::Uuid::new_v4().simple().to_string() }

/// A byte range of a flush holding one table's rows: a producer's batch, or a view's output.
#[derive(Serialize, Deserialize, Clone)]
pub struct Part {
    pub table: String,
    pub off: u64,
    pub len: u64,
    pub rows: u64,
    pub src: Option<Src>, // None = derived by a view
    /// An INSERT without a column list: the table's `TableMeta::placed` its node put the values by, which the leader
    /// checks (`Ack::moved`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<u64>,
    /// The ids of the rules (`TableMeta::rule_ids`) its rows were checked against, as the node that wrote them had the table
    /// then: the leader refuses them as stale (`Ack::stale`) when the table has other ones now. None: checked against no
    /// such rules (a derived part, a leader's own append, or a node from before this field: not checked here, as before).
    /// Wire only: a segment keeps no such list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<Vec<String>>,
    /// The CHECKs, NOT NULLs and VARCHAR lengths its rows were checked against (`TableMeta::held_to`), refused as stale the same way when the
    /// table has other ones now (invariant 553). Wire only, and beside `rules`: a leader from before reads those alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<u64>,
    /// Each parent an enforced FOREIGN KEY of its rows was looked up in, with the commit it was read as of (the earliest): the
    /// leader refuses them as stale (`Ack::stale`) when that parent let a key go since, or may have. Wire only, as `rules`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parents: BTreeMap<String, u64>,
    /// The owner of the row locks its rows were changed under (`locked_by`), where the leader's grants cover them all: no `COMMIT` that
    /// holds its own rows' locks writes one of them, so none is read again for these (`Written::loaded`). Wire only, as `rules`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locked: Option<String>,
}

impl Part {
    /// Were its rows checked against other rules than the ones `m`, the table now, has: they are checked again where they
    /// were made. Never so for rows that say nothing of it (`rules`).
    fn outdated(&self, m: &TableMeta) -> bool {
        self.rules.as_ref().is_some_and(|ids| !ids.iter().map(String::as_str).eq(m.rule_ids())) || self.held.is_some_and(|held| held != m.held_to())
    }
}

/// The rules a write's rows were checked against, as the node that wrote them had the table (`TableMeta::against`): the ids of
/// those that keep, leave out or count a row (`TableMeta::rule_ids`), and what every row is held to (`TableMeta::held_to`). By
/// default, those of a table with none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Against {
    pub ids: Vec<String>,
    pub held: u64,
    /// As `Part::parents`: the parents an enforced key's rows were read as of.
    pub parents: BTreeMap<String, u64>,
    /// As `Part::locked`.
    pub locked: Option<String>,
}

impl Against {
    /// What a leader's own append says: its rules were looked at under the lake's lock, so only the parents it read are kept.
    pub fn read_at(parents: BTreeMap<String, u64>) -> Option<Against> { (!parents.is_empty()).then(|| Against { parents, ..Default::default() }) }
}

/// One node's flush: its parts, whose bytes are at `path` (written by the node) or in `data`. Or,
/// with `reserve` or `block`, no rows: a request for that many commit numbers, whose rows a writer
/// stamps itself (the number as their `_version`), and for a block of row ids (`sys.rs`). Or none of these: a barrier
/// (`barrier`), answered once every flush sequenced before it is committed.
#[derive(Serialize, Deserialize, Default)]
pub struct Flush {
    pub path: String,
    pub parts: Vec<Part>,
    #[serde(skip)]
    pub data: Bytes,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reserve: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub block: bool,
    /// With `block`: for rows this process stamps itself (`Sequencer::block`), which only its own later commits carry. No commit
    /// of its own: the counter's move goes in with the catalog's next write (`Catalog::along`). Never sent.
    #[serde(skip)]
    pub own: bool,
    /// Row ids' blocks nobody takes: a branch's counters moved past its base's (`branch::refresh`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub blocks: u64,
    /// A file commit (the leader's own, under the lake's lock: `adopt::file`): files into tables
    /// and out of them, in this commit, as its segment names them (`Segment::files`).
    #[serde(skip)]
    pub filed: Vec<Filing>,
    /// No rows: a sequence's counter to move (`seq.rs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<crate::sequencer::Op>,
    /// Made under the lake's lock: by the leader's change path (`change::submit`), which checked its rows against the
    /// tables' UNIQUE constraints, or a file commit's (`adopt::file`). One change, written whole or not at all (the rows it
    /// takes out of an append table went without the ones it put in their place, invariant 550), and no hold stops it. Never
    /// sent: a flush from another node is never checked.
    #[serde(skip)]
    pub checked: bool,
    /// Tables' entries to write in this commit (a transaction's CREATE TABLEs and ALTER TABLEs, made by the leader under the
    /// lake's lock: `txn::write_changes`), whose rows its parts carry, packed for them (`pack_as`): the flush is then written
    /// whole or not at all. Never sent.
    #[serde(skip)]
    pub defined: Vec<(String, Arc<TableMeta>)>,
    /// Catalog records to put and to delete in this commit (a transaction's DROP TABLEs, and what goes with its ALTER TABLEs,
    /// worked out by the leader under the lake's lock: `txn::write_changes`): the flush is then written whole or not at all, as with `defined`. Never sent.
    #[serde(skip)]
    pub puts: Vec<(String, Vec<u8>)>,
    #[serde(skip)]
    pub deletes: Vec<String>,
    /// Sequences that exchange their names in this commit, by pairs (`sequencer::Held::swap`): a table made again takes the
    /// sequence's name of the one the commit drops (`seq::again`). Their acks come after the parts', in order. Never sent.
    #[serde(skip)]
    pub swaps: Vec<(String, String)>,
    /// The commit its views' rows were derived as of (`Lake::visible` as it was packed): what they read of the tables a view
    /// joins is that commit's (M18b2). 0: not said (a node from before).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub packed: u64,
    /// The views its views' rows were made by. Empty: it feeds none, or doesn't say (a node from before).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub made_by: MadeBy,
    /// The appends to these tables held while it is sequenced (`views::holding`: the sources of the GROUP BY views that join
    /// a table it writes, M18b2). Never sent.
    #[serde(skip)]
    pub hold: Option<Hold>,
    /// The tables whose rows it was worked out from, or its checks read, each with the commit they were read at (a change's keyed
    /// table, `change::commit`; a transaction's COMMIT, `txn::write_changes`): rows a loading door sequenced since, which waits for
    /// no lock and no gate, send it back (`Ack::behind`, invariant 558). Never sent.
    #[serde(skip)]
    pub read: BTreeMap<String, u64>,
    /// The tables this flush takes keys away from. Never sent: a part that read a key of one of them, before, is sent back.
    #[serde(skip)]
    pub lets_go: Vec<String>,
    /// The tables whose rows it looked in for one that names a key it takes away, each with the commit it read them as of: any row
    /// or file one took since, whoever wrote it, sends it back (`Ack::behind`). Never sent.
    #[serde(skip)]
    pub children: BTreeMap<String, u64>,
    /// Made under `Sequencer::alone`'s hold by a keyed write's leader (`constraints::landed_alone`): a flush of its own, which a pause
    /// holds as it holds the others, but which that hold does not (it is its own). Never sent.
    #[serde(skip)]
    pub alone: bool,
    /// Sent by a node that is leaving, for its own lines (`later_ok`): nobody waits for its rows, so the leader answers once they
    /// are queued, not once committed (`answer_flush`). An older leader ignores it, and answers as it did.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub later: bool,
}

impl Flush {
    /// Whose write it is, by which an answer lost is told (`Refusal::told`): its first rows' producer, or, when it changes
    /// tables with no rows (a transaction's CREATE TABLE), one of its own, as a resend is another. None: no write of a
    /// client's (numbers, ids, a sequence's move, a barrier).
    pub fn producer(&self) -> Option<String> {
        let changes = !(self.filed.is_empty() && self.defined.is_empty() && self.puts.is_empty() && self.deletes.is_empty());
        self.parts.iter().find_map(|p| p.src.as_ref()).map(|s| s.producer.clone()).or_else(|| changes.then(|| "txn:".into()))
    }

    /// The rows it puts in the log.
    fn rows(&self) -> u64 { self.parts.iter().map(|p| p.rows).sum() }

    /// Asks nothing of a commit: no rows, files, numbers, blocks or sequence (`Sequencer::hold`). Alone in its batch, it
    /// writes no commit: it is answered once the commit before it is (`commit`).
    fn barrier(&self) -> bool {
        self.parts.is_empty() && self.path.is_empty() && self.data.is_empty() && self.reserve == 0 && !self.block && self.blocks == 0 && self.filed.is_empty() && self.sequence.is_none() && self.defined.is_empty() && self.puts.is_empty() && self.deletes.is_empty() && self.swaps.is_empty()
    }

    /// Does it write something a statement answers for (`landing`)? Not where it only takes numbers, ids or a sequence's
    /// values, or is a barrier, which a stopped statement leaves behind unused.
    fn answered_for(&self) -> bool {
        let takes = self.sequence.as_ref().is_none_or(|op| matches!(op, crate::sequencer::Op::Take { .. }));
        !(takes && self.parts.is_empty() && self.filed.is_empty() && self.defined.is_empty() && self.puts.is_empty() && self.deletes.is_empty() && self.swaps.is_empty())
    }
}

/// One table's part of a file commit: the table as it is to be, the files it takes out already
/// taken, and the files it takes in (whose lineage, if they need one, the sequencer completes:
/// their rows' `_version` and times are this commit's).
pub struct Filing {
    pub table: String,
    pub meta: TableMeta,
    pub added: Vec<DataFile>,
    pub removed: Vec<DataFile>,
    pub deleted: Vec<(DataFile, Vec<crate::scan::Delete>)>,
    pub also: Vec<(String, Vec<u8>)>, // catalog writes of the same commit beside the table's entry (a COPY INTO file's record)
    pub gone: Vec<String>,            // keys the same commit deletes (the job mark of a version the record replaces)
    pub by: Option<By>,               // (who made its files: `Filed::by`)
}

fn is_zero(n: &u64) -> bool { *n == 0 }

/// A log row's place (`_ord`, a Kafka offset): its segment's number, then its position among the
/// table's rows there. A segment holding more of one table's rows than the low bits count takes
/// the numbers after it too (`commit`), so the places never meet, and 40 bits of segment numbers
/// last 34 years at 1,000 commits a second (ADR-029 §11).
pub const ORD_BITS: u32 = 24;

pub fn ord(seg: u64, row: u64) -> u64 { (seg << ORD_BITS) + row }

#[derive(Serialize, Deserialize, Clone, Copy, Default)]
pub struct Ack {
    pub seg: u64,
    pub duplicate: bool, // this seq was already committed: nothing to do
    pub conflict: bool,  // `prev` didn't match: someone else committed first; re-read and retry
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refused: bool, // rows for a table with a UNIQUE constraint that the leader's check didn't make
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub gone: bool, // rows for a table that isn't there (renamed or dropped as they came)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub moved: bool, // rows put by the table's columns in another order than its own now (a move its node hadn't seen: `Part::placed`)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool, // rows a node packed before the table's rules changed or views joined it, or a parent let a key go since they read it (`Part::rules`, `Part::parents`, `TableMeta::looked_up`)
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kept: bool, // rows for a table another format keeps (I9d's net: its rows never go through Pondra's log); `refused` is set too
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub met: bool, // a keyed write's rows that came after its keys were looked up (`Src::keys`): they were not written; look again, send again
    #[serde(skip)]
    pub behind: bool, // a table it read took a door's rows since (`Flush::read`), or a table it looked in for rows that name a key it takes away took any since (`Flush::children`): its leader, who alone asks, reads it again
    #[serde(default)]
    pub row: u64, // where the rows start among the table's rows in `seg` (their `_ord`: `ord(seg, row)`)
    #[serde(default)]
    pub ms: u64, // a reservation's commit time
    #[serde(default)]
    pub block: u64, // a reservation's block of row ids
}

impl Ack {
    /// Its rows are in, by this flush: nothing refused them, sent them back, or found them in already.
    pub fn clean(&self) -> bool {
        let Ack { duplicate, conflict, refused, gone, moved, stale, kept, met, behind, seg: _, row: _, ms: _, block: _ } = *self;
        !(duplicate || conflict || refused || gone || moved || stale || kept || met || behind)
    }
}

/// A reservation: a commit number of its own and its time (the `_version` and times of rows a
/// writer stamps itself), and a block of row ids for them (`sys.rs`).
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Reserved {
    pub version: u64,
    pub ms: u64,
    pub block: u64,
}

/// The sequencer's answer: an ack per part, or (rarely) "these parts are retries of committed
/// batches: send the flush again without them", when views derived rows from them.
#[derive(Serialize, Deserialize)]
pub enum Outcome {
    Acks(Vec<Ack>),
    Retry(Vec<(usize, Ack)>),
    Refused(String), // (a sequence's op that can't be: `seq::Held`)
}

impl Outcome {
    /// What a flush that moves a sequence's counter alone was answered: its ack, or why not.
    pub fn sequence(self) -> Result<Ack> {
        match self {
            Outcome::Acks(a) if !a.is_empty() => Ok(a[0]),
            Outcome::Refused(e) => Err(anyhow!("{e}")),
            _ => Err(anyhow!("no answer from the sequencer")),
        }
    }
}

// ---------------------------------------------------------------- the batcher (every node)

/// Do a table's rows go through its leader's checked append, under the lake's lock (`constraints::queue`), not the log's
/// plain queue? An enforced UNIQUE's are checked there (`constraints.rs`); a table GROUP BY views join has their groups
/// worked out again there, as an INSERT's are (M18b2); a keyed table views kept from each change follow has the rows its
/// batch replaces looked up there, once per batch, and handed back to them (`TableMeta::taken_back`, keyed views B3). The
/// one rule: this lake's queue (`Log::queued`) and a row door's batch into another database's table (`write::flush_there`)
/// both ask it, and the sequencer refuses as stale what a node that didn't route it sent (`commit`, step 2).
pub fn routed(meta: &TableMeta) -> bool { meta.enforced() || meta.looked_up || meta.taken_back }

/// Do `src`'s rows go that way: a `routed` table's, but for a change that gives its UNIQUEs no value (`Src::keeps_uniques`).
pub fn checked_there(meta: &TableMeta, src: &Src) -> bool { routed(meta) && (meta.looked_up || meta.taken_back || !src.keeps_uniques(meta)) }

/// Rows `shape` made for a table's rules (the engine's `rules::Shaped`), with the rules they were shaped for: the log takes them
/// without checking them again while the table's rules are the same (R9), and commits the rows their checks derived with them.
pub trait ShapedRows: Clone + Send + Sync + 'static {
    /// The table's rules, as the rows were shaped for them.
    fn made_for(&self) -> &Arc<crate::table_record::Table>;
    /// The rows their checks' findings make, committed with them (`Append::also`).
    fn derived(&self) -> &[(String, RecordBatch)];
    /// The rows, and whether their checks found anything (then `derived` must hold the rows it makes).
    fn into_rows(self) -> (RecordBatch, bool);
    /// The parents their enforced keys were read as of (`Part::parents`).
    fn parents(&self) -> BTreeMap<String, u64>;
}

pub struct Append {
    pub table: String,
    pub src: Src,
    pub batch: RecordBatch, // may be empty: then only the producer's seq advances
    pub ack: oneshot::Sender<Result<Ack, Refusal>>,
    pub placed: Option<u64>, // (`Part::placed`: an INSERT without a column list's, `placed_for`)
    /// The rules the rows were checked against (`Part::rules`, `Part::held`): None for a leader's own append, which is checked
    /// under the lake's lock, so it never looks stale.
    pub rules: Option<Against>,
    /// Rows its own rows' checks derived (their counts and the rows they left out: `views::table_checked`), committed in its
    /// flush as parts no producer names, packed after every append's part (`pack_seeded`): a duplicate takes them out of the
    /// flush with it (`commit`'s `Retry`), so they commit once, with its rows.
    pub also: Vec<(String, RecordBatch)>,
    /// What the views that follow its table derive from in place of its rows (`views::derive`), by table: a keyed table's
    /// change gives its rows without their delete markers, and the rows it replaces as `{t}$deleted` holds an append table's
    /// (`change::appends`, from the rows the change found). Never stored, so a flush sent on carries none.
    pub followed: Option<Vec<(String, RecordBatch)>>,
}

impl Append {
    /// The same rows, for another flush; whoever waits for this one's ack isn't told of it.
    pub fn again(&self) -> Append {
        let Append { table, src, batch, ack: _, placed, rules, also, followed } = self;
        Append { table: table.clone(), src: src.clone(), batch: batch.clone(), ack: oneshot::channel().0, placed: *placed, rules: rules.clone(), also: also.clone(), followed: followed.clone() }
    }

    /// What the views that follow its table derive from (`views::derive`): `followed`, else its rows.
    fn derived_from(&self) -> Vec<(String, RecordBatch)> {
        self.followed.clone().unwrap_or_else(|| vec![(self.table.clone(), self.batch.clone())])
    }
}

/// Why an append failed, as its producer hears it. `lost`: the flush went out and no answer came back (the request failed
/// in transit, the sequencer's reply was lost), so the append may still commit (ADR-067 §7: its row locks wait for their lease).
#[derive(Debug)]
pub struct Refusal {
    pub why: String,
    pub lost: bool,
}

impl Refusal {
    /// The error `producer` hears (`Src::producer`). An answer lost may still commit, and what sending the append again does
    /// is the producer's (`lands_once`). Sent again under its own producer and sequence, or a job its client named, it lands
    /// once (the sequencer's duplicate): 08006 (connection_failure), as a node that went mid-request is, which the clients
    /// send again. A producer with no name asked for at least once: 08006 too, and it may land twice. A job or transaction
    /// made here, for a statement, transaction or COPY its client sent with none: the resend is another, so it is 40003
    /// (statement_completion_unknown, as CockroachDB answers an ambiguous result), in words that promise nothing (audit
    /// 12-21 H1). Not 08007: Npgsql's `IsTransient` takes it as one to send again, and so EF Core's retries do (L3's review of
    /// #1944); neither it nor our clients send 40003 again. Its own words come first; the code's follow.
    pub fn told(self, producer: &str) -> anyhow::Error {
        let words = match (self.lost, lands_once(producer)) {
            (false, _) => return self.into(),
            (true, Some(true)) => ("08006", "it may still commit: sent again, it lands once"),
            (true, None) => ("08006", "it may still commit: sent again, it may land twice, as a producer with no name asks (at least once)"),
            (true, Some(false)) => ("40003", "it may have committed: look before sending it again. A write sent with a job of its own (`?job=`, the clients' `job=`) lands once however often it is sent"),
        };
        crate::codes::coded(words.0, words.1).context(self)
    }
}

/// A write sent to the node that leads its lake (`to`), and that leader's whole answer. When none came to a call that may
/// have reached it (its connection broke, its answer broke off, or a proxy between them answered for it), the write may
/// have landed: the error is what `producer` hears of an answer lost (`Refusal::told`), never one that says to send it
/// again (audit 12-22 H2). A leader that was never reached wrote nothing, and the call's own error says so. It is on its way
/// until then (`landing::post`): no cancel or timeout says it was stopped.
pub async fn ask_leader(node: &crate::node_state::NodeState, to: &str, write: calls::Call, producer: impl FnOnce() -> String) -> Result<calls::Reply> {
    let e = match crate::landing::post(node, to, write).await {
        Err(e) if calls::unsent(node, &e) || crate::landing::stopped(&e) => return Err(e),
        Err(e) => e,
        // (a node's own refusal names its SQLSTATE, or is a 503 made before the write ran; 502 and 504 are a proxy's)
        Ok(r) if matches!(r.status, 502 | 504) && r.sqlstate.is_none() => anyhow!("HTTP status {}", r.status),
        Ok(r) => return led(to, r),
    };
    Err(lost(to, e, &producer()))
}

/// What `producer` hears when the answer of the leader at `to` to its write was lost, as `e` says (`Refusal::told`).
pub fn lost(to: &str, e: anyhow::Error, producer: &str) -> anyhow::Error { Refusal { why: format!("the answer of the leader at {to} was lost ({e:#})"), lost: true }.told(producer) }

/// A statement's error, where something it did before stands, as `why` says: refused as never run (57P03: its leader moved, or
/// its node catches up), a client sends the whole of it again by itself, which would do that part twice, or meet it. So it is
/// told as one to look into first (40003). Any other error is the client's own to answer.
pub fn stands(e: anyhow::Error, why: &str) -> anyhow::Error {
    match crate::codes::of(&e) == "57P03" {
        true => crate::codes::coded("40003", why.to_string()).context(format!("{e:#}")),
        false => e,
    }
}

/// Whether an append from `producer` sent again lands once: `Some(true)` when its sender sends it again under the same
/// producer and sequence (a door's producer, Kafka's idempotent one, a task's, a job its client named), `Some(false)` when
/// the resend is another producer (a statement's job made here, `auto_job`; a transaction's own id, not its client's job;
/// a COPY's, made for each COPY), `None` for a producer with no name, which asked for at least once.
fn lands_once(producer: &str) -> Option<bool> {
    match producer.split_once(':') {
        _ if producer.is_empty() => None,
        Some(("sql" | "job", job)) => Some(!made_here(job)), // (`job:`, an INSERT's files)
        Some(("txn", rest)) => Some(rest.strip_prefix("job-").is_some_and(|job| !made_here(job))), // (`txn:job-{job}:…` named; `txn:{id}:…` a transaction's own)
        Some(("copy", _)) => Some(false),
        _ => Some(true),
    }
}

impl From<String> for Refusal {
    fn from(why: String) -> Refusal {
        Refusal { why, lost: false }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

impl std::error::Error for Refusal {}

/// Does an append's error say its answer never came (`Refusal::lost`)?
pub fn unanswered(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Refusal>().is_some_and(|r| r.lost)
}

pub struct Log {
    tx: mpsc::Sender<Append>,
    lake: Arc<Lake>,
}

/// A producer's batches are numbered from 1: its last seq is 0 until one commits.
pub const SEQ_FROM_1: &str = "a producer's batches count from seq=1 (seq 0 would be taken for a batch already written)";

/// Where flushes go: the sequencer in this process (the leader), or the leader over HTTP.
#[derive(Clone)]
pub enum To {
    Local(Arc<Sequencer>),
    /// The leader's address, and its lake's bell for a flush the leader didn't take (`Kept::untaken`), and the node that sends
    /// to it.
    Leader(String, Arc<tokio::sync::Notify>, Arc<crate::node_state::NodeState>),
}

impl To {
    /// The leader at `addr`, for lake `lake`'s flushes.
    pub fn leader(lake: &Lake, addr: String) -> To { To::Leader(addr, lake.log.untaken.clone(), lake.node.clone()) }

    /// A commit number of its own, its time, and a block of row ids (`Sequencer::reserve`).
    pub async fn reserve(&self) -> Result<Reserved> { self.ask(Flush { reserve: 1, block: true, ..Default::default() }).await }

    /// A block of row ids only.
    pub async fn block(&self) -> Result<u64> { Ok(self.ask(Flush { block: true, ..Default::default() }).await?.block) }

    /// Move a sequence's counter (`seq.rs`): the sequencer's ack, or why not.
    pub async fn sequence(&self, op: crate::sequencer::Op) -> Result<Ack> {
        self.outcome(Flush { sequence: Some(op), ..Default::default() }).await?.sequence()
    }

    async fn ask(&self, f: Flush) -> Result<Reserved> { reserved(self.outcome(f).await?) }

    async fn outcome(&self, f: Flush) -> Result<Outcome> {
        match self {
            To::Local(seq) => seq.submit(f).await,
            To::Leader(addr, untaken, node) => {
                let call = calls::Call::post("/cluster/commit", encode_flush(&f)?);
                // (a sequence set, by no job of its client's: once more, after others took values of it, it would give those out again)
                let reply = if f.answered_for() { ask_leader(node, addr, call, || "copy:".into()).await } else { calls::lead(node, addr, call).await.and_then(|r| led(addr, r)) };
                reply.inspect_err(|_| untaken.notify_one())?.checked()?.json().await
            }
        }
    }
}

/// The leader's answer to a write, or the refusal of one that doesn't lead this node's term (421, `peers::commit`,
/// `server::its_term`): made before anything ran, so the write is refused as never run (57P03), and its client sends it
/// again, to this node once it follows the leader there is, or to another.
pub fn led(addr: &str, r: calls::Reply) -> Result<calls::Reply> {
    anyhow::ensure!(r.status != 421, "{addr} no longer leads: this node follows the next leader in a moment, ask again");
    Ok(r)
}

/// A reservation's answer.
fn reserved(o: Outcome) -> Result<Reserved> {
    match o {
        Outcome::Acks(a) if !a.is_empty() => Ok(Reserved { version: a[0].seg, ms: a[0].ms, block: a[0].block }),
        _ => Err(anyhow!("no reservation")),
    }
}

/// `rows` new row ids for rows this process stamps (a new block from `to` when its own runs out: a leader's own costs no
/// commit, `Sequencer::block`). For no rows it only asks for a block where none is held, so that the rows to come find one: a guest
/// that follows its leader in a bucket asks as it starts (`Node::start`), and the block's commit goes in beside its statement.
/// Who comes while a block is asked for waits for it: one of its own would be a commit more, after that one. Where none came, each
/// asks for itself.
pub async fn ids(lake: &Lake, to: &To, rows: u64) -> Result<i64> {
    let mut waited = false;
    loop {
        if let Some(first) = lake.ids.take(rows) {
            return Ok(first);
        }
        let asks = lake.ids.asked.try_lock();
        if asks.is_err() && !std::mem::replace(&mut waited, true) {
            drop(lake.ids.asked.lock().await);
            continue;
        }
        lake.ids.refill(match to {
            To::Local(seq) => seq.block().await?,
            To::Leader(..) => to.block().await?,
        });
    }
}

/// Every row of these appends with its `_row_id`, as they go into the log (`sys.rs`).
pub async fn stamp(lake: &Lake, to: &To, pending: &mut [Append]) -> Result<()> {
    for a in pending.iter_mut().filter(|a| a.batch.num_rows() > 0) {
        a.batch = crate::row_stamps::stamp(&a.batch, ids(lake, to, a.batch.num_rows() as u64).await?)?;
    }
    Ok(())
}

impl Log {
    pub fn start(lake: Arc<Lake>, flush: Duration, to: To) -> Log {
        let (tx, mut rx) = mpsc::channel::<Append>(100_000);
        let me = lake.clone();
        let (to, slots) = (Arc::new(to), Arc::new(tokio::sync::Semaphore::new(FLUSHES_IN_FLIGHT)));
        let node = lake.node.clone();
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let (mut last, mut turn) = (tokio::time::Instant::now(), None);
            while let Some(first) = rx.recv().await {
                // While all flush slots are busy, appends queue up; then they all go in one flush.
                let slot = slots.clone().acquire_owned().await.expect("never closed");
                let (deadline, mut pending) = (last + flush, vec![first]);
                while let Ok(Some(a)) = tokio::time::timeout_at(deadline, rx.recv()).await {
                    pending.push(a);
                }
                last = tokio::time::Instant::now();
                let (lake, to) = (lake.clone(), to.clone());
                let (done, next) = oneshot::channel();
                let turn = std::mem::replace(&mut turn, Some(next));
                // (the node's own work, whoever's rows: the views each flush derives plan as the node)
                let n = lake.node.clone();
                n.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
                    send(&lake, &to, pending, turn, done).await;
                    drop(slot);
                });
            }
        });
        Log { tx, lake: me }
    }

    /// Append and wait for the ack (the write is committed).
    pub async fn append(&self, table: String, src: Src, batch: RecordBatch) -> Result<Ack> {
        self.queue(table, src, batch).await?.await
    }

    /// `append`, for rows `shape` made (`queue_shaped`), with the rows their checks derived.
    pub async fn append_shaped(&self, table: String, src: Src, rows: impl ShapedRows) -> Result<Ack> {
        self.queue_shaped(table, src, rows).await?.await
    }

    /// `ack`, or, when it says the batch was overtaken on its way to the leader by the one after it (a
    /// follower's flushes race: invariant 29), the batch sent again: its predecessor is committed by the time
    /// this answer is read, so it goes through at once. A conflict that stays is a real gap, tried again for
    /// at most 5 s with a pause that doubles from 10 ms, so it costs a dozen flushes (each over 64 KB writes
    /// a segment), never a hundred. The doors that pipeline (Kafka's, Flight's) read their answers in order.
    pub async fn sent_again<R: ShapedRows>(&self, mut ack: Result<Ack>, table: &str, src: &Src, rows: &R) -> Result<Ack> {
        let (mut pause, until) = (Duration::ZERO, Instant::now() + Duration::from_secs(5));
        while matches!(&ack, Ok(a) if a.conflict) && Instant::now() < until {
            tokio::time::sleep(pause).await;
            pause = (pause * 2).clamp(Duration::from_millis(10), Duration::from_secs(1));
            ack = self.append_shaped(table.to_string(), src.clone(), rows.clone()).await;
        }
        ack
    }

    /// Queue rows now and get their ack later: rows queued one after another commit in that
    /// order, so a client can have several batches in flight (the Kafka protocol does).
    pub async fn queue(&self, table: String, src: Src, batch: RecordBatch) -> Result<impl std::future::Future<Output = Result<Ack>> + use<>> {
        self.queued(table, src, batch, None, vec![], Default::default()).await
    }

    /// `queue`, for rows `shape` made for the table as it is now: they are not checked again while the table's rules are
    /// the same (a commit since makes a new entry, whose `Table` is equal when nothing a write checks has changed). They are
    /// when the table changed between the door and this queue (R9).
    /// The rows their checks derived (`Shaped::derived`) go with them.
    pub async fn queue_shaped<R: ShapedRows>(&self, table: String, src: Src, rows: R) -> Result<impl std::future::Future<Output = Result<Ack>> + use<R>> {
        let (made_for, also, parents) = (rows.made_for().clone(), rows.derived().to_vec(), rows.parents());
        let (batch, found) = rows.into_rows();
        anyhow::ensure!(found != also.is_empty(), "{table}: a write's checks' findings weren't made into rows (`Writer::queue`)");
        self.queued(table, src, batch, Some(made_for), also, parents).await
    }

    /// The queue both doors use. `made_for` is the table the rows were shaped for, if they were: the rows are checked again
    /// (held forms, then the rules) only when the table is not that one.
    async fn queued(&self, table: String, src: Src, batch: RecordBatch, made_for: Option<Arc<crate::table_record::Table>>, also: Vec<(String, RecordBatch)>, parents: BTreeMap<String, u64>) -> Result<impl std::future::Future<Output = Result<Ack>> + use<>> {
        if crate::frozen::frozen(&self.lake) {
            return Err(crate::frozen::refused(Some(&self.lake.url))); // (every door's rows: HTTP, Kafka, Flight, COPY)
        }
        // (the rules the rows are checked against: this node's entry, as they are shaped or checked here, `Part::rules`)
        let (batch, against) = match self.lake.cat.meta(&table_key(&table)).await? {
            Some(m) => {
                let rules = m.rules()?;
                let batch = match &made_for {
                    Some(t) if crate::table_record::Table::same(t, &rules) => batch,
                    // (checks that keep or leave out a row changed: what they found is the old ones'; or a column came with a value for
                    // every row, which these lack. Sent again, they are shaped anew)
                    Some(t) if t.expect != rules.expect || t.links != rules.links || t.filled != rules.filled || t.kept_for != rules.kept_for => return Err(crate::codes::coded("40001", format!("could not serialize the write into {table}: its checks or columns changed while its rows were on their way. Send them again"))),
                    // (rows nothing shaped, as a door and a streaming task shape theirs: what checks that keep or leave out a row find has no commit to go with here)
                    None if rules.decides() => return Err(crate::codes::coded("0A000", format!("{table}'s EXPECT, ON VIOLATION DROP ROW and FOREIGN KEY checks don't reach this way of writing yet"))),
                    _ => checks(|c| c.rows)?(&rules, &table, batch)?, // (NOT NULL, and jsonb in its own form, whichever door the rows came in by)
                };
                let against = Against { parents, locked: LOCKED.try_with(Clone::clone).ok(), ..m.against() };
                // (a keyed write met before goes to its leader too: it lands there, looked up again, `constraints::landed_alone`)
                if checked_there(&m, &src) || src.keys.is_some_and(|k| k.alone) {
                    let by = WorkedBy { rules: Some(against.ids), placed: placed_for(&table), parents: against.parents };
                    // (an enforced UNIQUE: checked on the leader, `constraints.rs`; a table GROUP BY views join: their groups
                    // worked out again there, under the lake's lock, as an INSERT's are: M18b2; a keyed table views kept from each
                    // change follow: the rows its batch replaces handed back to them there, B3)
                    // (its commit is marked on its way where it is made: `landing`)
                    return Ok(Either::Right(checks(|c| c.routed)?(self.lake.clone(), m, table, src, batch, also, by)?));
                }
                (batch, against)
            }
            None => (batch, Against::default()),
        };
        let (ack, rx) = oneshot::channel();
        crate::metrics::add(&self.lake.node.metrics.rows_in, batch.num_rows() as u64);
        let placed = placed_for(&table);
        let producer = src.producer.clone(); // (what its producer hears of an answer lost: `Refusal::told`)
        let place = self.tx.reserve().await.map_err(|_| anyhow!("log closed"))?;
        let way = crate::landing::under_way()?; // (once queued, it lands whoever waits for it)
        place.send(Append { table, src, batch, ack, placed, rules: Some(against), also, followed: None });
        Ok(Either::Left(async move {
            match rx.await {
                Ok(answer) => {
                    way.landed();
                    answer.map_err(|r| r.told(&producer))
                }
                // (the batcher ended before it answered: the append may have gone to the sequencer. A follower that restarts in
                // place as its leader comes back at its own address ends its flushes so: L3, #1929's resilience run, 12-20)
                Err(_) => Err(Refusal { why: "the answer to the append was lost".into(), lost: true }.told(&producer)),
            }
        }))
    }
}

/// One flush, to the sequencer. Flushes are encoded side by side, but reach this node's
/// sequencer in the order they were cut (`turn`: the previous one is there; `done`: this one
/// is), so a producer's pipelined batches commit in order.
async fn send(lake: &Lake, to: &To, mut pending: Vec<Append>, mut turn: Option<oneshot::Receiver<()>>, done: oneshot::Sender<()>) {
    let (mut done, mut waits) = (Some(done), 0);
    while !pending.is_empty() {
        // (set while the flush is with the leader or the sequencer and no answer has come back: an error then is a lost
        // answer, and the appends in it may still commit. Errors before that, and an HTTP response, are answers)
        let mut unanswered = false;
        let outcome = async {
            stamp(lake, to, &mut pending).await?;
            let mut f = pack(lake, &pending).await?;
            if let Some(turn) = turn.take() {
                let _ = turn.await; // (an error: the previous one gave up; its turn is over either way)
            }
            match to {
                To::Local(seq) => {
                    unanswered = true;
                    let reply = seq.enqueue(f).await?;
                    drop(done.take());
                    let outcome = reply.reply.await.map_err(|_| anyhow!("the sequencer stopped before it answered"))?; // (its producer's code: `queue`)
                    unanswered = false;
                    anyhow::Ok(outcome)
                }
                To::Leader(addr, untaken, node) => {
                    f.later = later_ok(lake, &f);
                    let request = calls::lead(&node, addr, calls::Call::post("/cluster/commit", encode_flush(&f)?));
                    drop(done.take()); // (sent in order; over HTTP they may still arrive out of order, rarely)
                    unanswered = true;
                    let response = request.await.inspect_err(|e| {
                        unanswered = !calls::unsent(node, e); // (a leader never reached took nothing: `ask_leader`)
                        untaken.notify_one(); // (its follow loop looks now: `cluster.rs`)
                    })?;
                    // (a 4xx is the leader's refusal, made before its sequencer took the flush; a 5xx, or a body lost on the
                    // way, may come after it did, so the rows may still commit: lost, as a dropped reply is here)
                    unanswered = !(400..500).contains(&response.status);
                    let outcome = led(addr, response)?.checked()?.json().await?;
                    unanswered = false;
                    Ok(outcome)
                }
            }
        };
        let outcome = outcome.await;
        match outcome {
            Ok(Outcome::Acks(acks)) => {
                for (a, ack) in pending.drain(..).zip(acks) {
                    let answered = answer(&a, ack);
                    let _ = a.ack.send(answered);
                }
            }
            Ok(Outcome::Refused(why)) => {
                for a in pending.drain(..) {
                    let _ = a.ack.send(Err(why.clone().into())); // (a sequence's answer, or a backup's: ADR-070)
                }
            }
            Ok(Outcome::Retry(retried)) => {
                if retried.is_empty() {
                    // (packed with views this node didn't know of yet, or for a table held while its entry
                    // moves: again, later each time, as a big flush is written to the bucket each time)
                    tokio::time::sleep(Duration::from_millis(10 << waits.min(6))).await;
                    waits += 1;
                }
                for (i, ack) in retried.into_iter().rev() {
                    let a = pending.remove(i);
                    let answered = answer(&a, ack);
                    let _ = a.ack.send(answered); // and go again with the rest
                }
            }
            Err(e) if refused(&e) && pending.len() > 1 => {
                // A row a hook refuses (a view's expectation) fails its own write, not the others it was
                // packed with: they go again without it.
                let n = pending.len();
                let mut kept = vec![];
                for a in pending.drain(..) {
                    let mut rows: BTreeMap<String, Vec<RecordBatch>> = BTreeMap::new();
                    a.derived_from().into_iter().for_each(|(t, b)| rows.entry(t).or_default().push(b));
                    match derived(lake, &rows, &BTreeMap::new()).await {
                        Err(e) if refused(&e) => drop(a.ack.send(Err(format!("{e:#}").into()))),
                        _ => kept.push(a),
                    }
                }
                if kept.len() == n {
                    kept.drain(..).for_each(|a| drop(a.ack.send(Err(format!("{e:#}").into())))); // (refused together only: all of them)
                }
                pending = kept;
            }
            Err(e) => {
                for a in pending.drain(..) {
                    // (the producer retries, maybe elsewhere; an answer lost on the way is `lost`: its locks wait for their lease)
                    let _ = a.ack.send(Err(Refusal { why: format!("{e:#}"), lost: unanswered }));
                }
            }
        }
    }
}

/// Whether a flush a leaving node sends its leader is one nobody waits for (`Flush::later`): only its own lines, which are all for
/// `pondra$` tables. A user's rows are never let go: their statement waits for their commit.
fn later_ok(lake: &Lake, f: &Flush) -> bool {
    lake.log.leaving.load(Ordering::Relaxed) && f.parts.iter().all(|p| p.table.starts_with("pondra$"))
}

/// The leader's answer to a flush sent to it (`peers::commit`). One with `later` is queued and let go, and answered with no
/// acks: nobody waits for its rows. Any other waits for its commit, as `submit` does.
pub async fn answer_flush(seq: &Sequencer, f: Flush) -> Result<Outcome> {
    if !f.later {
        return seq.submit(f).await;
    }
    let parts = f.parts.len();
    seq.enqueue(f).await?.unawaited();
    Ok(Outcome::Acks(vec![Ack::default(); parts]))
}

/// What rows for a table another format keeps are answered (I9d: its rows never go through Pondra's log).
pub fn kept(table: &str) -> String { format!("{table}'s versions are kept by another format (CREATE TABLE … USING …): its rows aren't written through Pondra's log") }

/// An append's answer: its ack, or why the sequencer refused it.
pub fn answer(a: &Append, ack: Ack) -> Result<Ack, Refusal> {
    if ack.kept {
        return Err(kept(&a.table).into());
    }
    match (ack.refused, ack.gone, ack.moved, ack.stale) {
        (_, true, _, _) if a.src.for_table.is_some() => Err(gone(&a.table).into()),
        (true, _, _, _) => Err(unchecked(&a.table).into()),
        (_, true, _, _) => Err(format!("no table {}", a.table).into()),
        (_, _, true, _) => Err(moved(&a.table).into()),
        (_, _, _, true) => Err(stale(&a.table).into()),
        _ => Ok(ack),
    }
}

tokio::task_local! {
    /// The statement's INSERT without a column list: its table and the order this node put its values by
    /// (`write::in_sql_order`).
    static PLACED: (String, u64);
    /// The owner whose row locks cover every row that is sent to the log (`locked_by`).
    static LOCKED: String;
}

/// `append`, which sends the log rows that the row locks of `owner` cover, each of them (`Part::locked`).
pub fn locked_by<F: std::future::Future>(owner: Option<String>, append: F) -> impl std::future::Future<Output = F::Output> + use<F> {
    match owner {
        Some(o) => Either::Left(LOCKED.scope(o, append)),
        None => Either::Right(append),
    }
}

/// The order the running statement put its values into `table` by, when it is an INSERT without a column list
/// (`write::in_sql_order`): what its rows (`Part::placed`) and files (`write::Files`) take to the leader, which refuses
/// them as 40001 when the table's columns moved since (`moved`). A node that hadn't seen a move yet filled the old order
/// (11-03 audit M9).
pub fn placed_for(table: &str) -> Option<u64> { placed().filter(|(t, _)| t == table).map(|(_, placed)| placed) }

/// The running statement's table and that order, for the leader a statement is sent to whole (`placed_for`).
pub fn placed() -> Option<(String, u64)> { PLACED.try_with(Clone::clone).ok() }

/// `run` with the statement's `placed` (`write::in_sql_order`): an INSERT without a column list, or one a page put by its
/// own order (`writer::insert_staged`), whose order is kept. A plain fn, so `run` is held once: an async fn would keep it as
/// its argument beside the scope it awaits (rust-futures rule 4: around a statement's, 528 KB where 264 KB will do).
pub fn placed_as<F: std::future::Future>(placed: Option<(String, u64)>, run: F) -> impl std::future::Future<Output = F::Output> + use<F> {
    match placed {
        Some(p) => Either::Left(PLACED.scope(p, run)),
        None => Either::Right(run),
    }
}

/// What the leader says of an INSERT without a column list whose node put its values by the columns' order before a move
/// it hadn't seen yet (`Ack::moved`, `write::record`): 40001, so it is run again, where it is placed anew.
pub fn moved(table: &str) -> String {
    format!("could not serialize the INSERT into {table}: its columns moved while it was written, so it fills them by an order that is gone. Run it again")
}

/// What the leader says of rows a node packed before their checks changed or views joined their table (`Ack::stale`,
/// `Part::rules`: an EXPECT or a FOREIGN KEY added, dropped or changed while they were written, or a column added with a value
/// for each row; or a GROUP BY view that joined the table since; or a parent of their enforced keys let a key go since they
/// read it, `Part::parents`): 40001, so they are written again, now.
pub fn stale(table: &str) -> String {
    format!("could not serialize the write into {table}: its columns, its checks or the views that join it changed while its rows were written. Run it again")
}

/// What the leader says of rows sent as a table's with no UNIQUE and no enforced FOREIGN KEY are, unchecked, where it has one by
/// now (`Ack::refused`: an ALTER TABLE … ADD or a COMMIT put it in while they were written): 40001, so the statement is run
/// again, where the leader checks its rows.
pub fn unchecked(table: &str) -> String {
    format!("could not serialize the write into {table}: a UNIQUE or a FOREIGN KEY constraint was added to it while its rows were written, so they weren't checked against it. Run it again")
}

/// What the leader says of rows made for one table (`Src::for_table`) whose name is no table's now, or another's (a DROP, a
/// RENAME or a SWAP came between, `Ack::gone`): 40001, so the statement is run again, on the table that has the name.
pub fn gone(table: &str) -> String {
    format!("could not serialize the write into {table}: it was dropped, or its name went to another table, while the write's rows were worked out. Run it again")
}

/// Encode the producers' batches and their views' output into one flush.
pub async fn pack(lake: &Lake, pending: &[Append]) -> Result<Flush> { pack_as(lake, pending, &[]).await }

/// `pack`, each table of `entries` packed for its entry there, not the lake's: a transaction's tables it makes or alters, whose
/// entries its commit writes (`Flush::defined`, `txn::write_changes`).
pub async fn pack_as(lake: &Lake, pending: &[Append], entries: &[(String, Arc<TableMeta>)]) -> Result<Flush> { pack_seeded(lake, pending, BTreeMap::new(), BTreeMap::new(), entries).await }

/// `pack`, the views deriving from `followed` too: rows a file commit puts into tables (and a
/// change's old ones, under `{t}$deleted`), which the flush doesn't carry itself; `followed_by`, the
/// producer whose commit put each table's there (`job:{job}`), as an append's is its `src.producer`.
pub async fn pack_with(lake: &Lake, pending: &[Append], followed: BTreeMap<String, Vec<RecordBatch>>, followed_by: BTreeMap<String, String>) -> Result<Flush> { pack_seeded(lake, pending, followed, followed_by, &[]).await }

/// The fewest rows a batch takes packed (`logged`): each packed column's mark is about 60 bytes in the stream's schema message,
/// which isn't compressed, so a smaller batch would grow.
const PACKED_ROWS: usize = 1024;

/// A batch as the log holds it: its row ids compacted (`row_stamps::compact`), and its numbers packed (`packed_rows::pack`) when
/// `small` (the lake is at `format::PACKED`) and it has `PACKED_ROWS` rows or more. Not on a page (`usize::BITS`): a page's program
/// holds no `pack`, and reads the packed rows of a log a node wrote.
fn logged(b: &RecordBatch, small: bool) -> Result<RecordBatch> {
    let compact = crate::row_stamps::compact(b)?;
    match small && usize::BITS == 64 && b.num_rows() >= PACKED_ROWS {
        true => crate::packed_rows::pack(compact),
        false => Ok(compact),
    }
}

/// Each part's rows as the log holds them (`logged`, then `encode_ipc`; no bytes for no rows), and their count in the part. Past a
/// slice of values on a thread that may block, so what is worked out beside it goes on (`pack_seeded`).
async fn encoded(parts: Vec<(Part, RecordBatch)>, small: bool) -> Result<Vec<(Part, Pieces)>> {
    let values: usize = parts.iter().map(|(_, b)| crate::answer::size(b)).fold(0, usize::saturating_add);
    let encode = move || {
        let one = |(part, b): (Part, RecordBatch)| {
            let bytes = if b.num_rows() > 0 { encode_pieces(&[logged(&b, small)?], slices_of, CompressionType::ZSTD)? } else { Pieces::default() };
            Ok((Part { rows: b.num_rows() as u64, ..part }, bytes))
        };
        crate::machine::own_work(values, || parts.into_iter().map(one).collect())
    };
    match values > SLICE && !crate::machine::process().one_loop() {
        true => tokio::task::spawn_blocking(encode).await?,
        false => encode(),
    }
}

/// `pack_with`, and `pack_as`'s `entries`.
async fn pack_seeded(lake: &Lake, pending: &[Append], followed: BTreeMap<String, Vec<RecordBatch>>, followed_by: BTreeMap<String, String>, entries: &[(String, Arc<TableMeta>)]) -> Result<Flush> {
    let packed = lake.visible(); // (its views read the tables they join as of this commit, or a later one: M18b2)
    let part = |table: &str, src: Option<Src>, placed: Option<u64>, against: Option<Against>| {
        let (rules, held, parents, locked) = against.map_or((None, None, Default::default(), None), |a| (Some(a.ids), Some(a.held), a.parents, a.locked));
        Part { table: table.into(), off: 0, len: 0, rows: 0, src, placed, rules, held, parents, locked } // (its place is given it as its bytes are laid down)
    };
    let mut appended: Vec<(Part, RecordBatch)> = vec![];
    // (each batch's producer, in its place: a view names the run its dropped rows came with, its hook's `derive`)
    let mut by: BTreeMap<String, Vec<String>> = followed.iter().map(|(t, b)| (t.clone(), vec![followed_by.get(t).cloned().unwrap_or_default(); b.len()])).collect();
    let mut by_table = followed;
    let mut metas: BTreeMap<String, Option<Arc<TableMeta>>> = entries.iter().map(|(t, m)| (t.clone(), Some(m.clone()))).collect(); // (the log keeps columns under their stored names: ADR-022)
    for a in pending {
        if !metas.contains_key(&a.table) {
            metas.insert(a.table.clone(), lake.cat.meta(&table_key(&a.table)).await?);
        }
        let stored = match &metas[&a.table] {
            Some(m) => m.to_stored(&a.batch)?,
            None => a.batch.clone(),
        };
        appended.push((part(&a.table, Some(a.src.clone()), a.placed, a.rules.clone()), stored));
        for (table, batch) in a.derived_from() {
            by_table.entry(table.clone()).or_default().push(batch);
            by.entry(table).or_default().push(a.src.producer.clone());
        }
    }
    // (after every append's part, so part i is append i: `send` takes a retried one out by its part's index)
    appended.extend(pending.iter().flat_map(|a| &a.also).map(|(table, batch)| (part(table, None, None, None), batch.clone())));
    // (side by side: a million line items take as long to compress as a view of them takes to join, and neither needs the other)
    let small = crate::format::at_packed(&lake.cat).await; // (once: the lake's format is read before both encodes below)
    let (appended, (made, made_by)) = tokio::try_join!(encoded(appended, small), derived(lake, &by_table, &by))?;
    let made = encoded(made.into_iter().map(|(table, batch)| (part(&table, None, None, None), batch)).collect(), small).await?;
    let (mut data, mut parts) = (Pieces::default(), vec![]);
    for (part, bytes) in appended.into_iter().chain(made) {
        parts.push(Part { off: data.len() as u64, len: bytes.len() as u64, ..part });
        data.append(bytes);
    }
    let mut f = Flush { parts, packed, made_by, ..Default::default() };
    if data.len() > inline_bytes(lake) {
        f.path = format!("log/{}-{:015}.seg", uuid::Uuid::new_v4().simple(), now_ms()); // (a random first part: every node's flushes spread over the key range, C5; the catalog holds each path)
        lake.put(&f.path, data.into_iter().collect::<object_store::PutPayload>()).await?;
        maybe_crash("after_seg_put", &lake.node);
    } else {
        f.data = data.whole().into();
    }
    Ok(f)
}

/// The body of POST /cluster/commit: u32 header length | JSON header | inline data.
pub fn encode_flush(f: &Flush) -> Result<Vec<u8>> {
    let head = serde_json::to_vec(f)?;
    Ok([&(head.len() as u32).to_le_bytes()[..], &head, &f.data].concat())
}

pub fn decode_flush(body: Bytes) -> Result<Flush> {
    let n = u32::from_le_bytes(body.get(..4).ok_or_else(|| anyhow!("empty flush"))?.try_into()?) as usize;
    let head = body.get(4..4usize.saturating_add(n)).ok_or_else(|| anyhow!("a flush cut short"))?; // (fuzzed: `tools/fuzz_doors.py`)
    let mut f: Flush = serde_json::from_slice(head)?;
    f.data = body.slice(4 + n..);
    Ok(f)
}

// ---------------------------------------------------------------- the sequencer (leader)

/// The rows in the log that aren't in files yet, of all tables, as the leader counts them (`Lake::backlog`): what makes writes wait
/// (`Pace`), the gauge, and whether an idle node still has something to do. Up as a commit is made, down as a fold lands, and set right by
/// each tiering round, which reads what each table there is has waiting (`passed`, invariant 577).
#[derive(Default)]
pub struct Backlog {
    rows: std::sync::atomic::AtomicU64,
    since: Mutex<Vec<(u64, u64)>>, // the rows of each commit since the last round's look, under its number
}

impl Backlog {
    pub fn rows(&self) -> u64 { self.rows.load(Ordering::Relaxed) }

    /// `rows` go in with commit `n`.
    pub fn add(&self, n: u64, rows: u64) {
        let mut since = self.since.lock().unwrap();
        if since.len() >= 4096 {
            // (no round looked for long, or none ever does: the older half is one entry from here on, under its last number)
            let older = since.drain(..2048).fold((0, 0), |a, b| (b.0, a.1 + b.1));
            since.insert(0, older);
        }
        match since.last_mut() {
            Some(last) if last.0 == n => last.1 += rows,
            _ => since.push((n, rows)),
        }
        self.rows.fetch_add(rows, Ordering::Relaxed);
    }

    /// A fold took `rows` out of the log.
    pub fn folded(&self, rows: u64) {
        let _one = self.since.lock().unwrap();
        self.rows.store(self.rows().saturating_sub(rows), Ordering::Relaxed);
    }

    /// The tables there are have `rows` waiting through commit `n`. What was counted before then is let go, with the rows whose table went:
    /// those of a table dropped with PURGE, or of a view dropped or made again, are folded by nobody.
    pub fn passed(&self, n: u64, rows: u64) {
        let mut since = self.since.lock().unwrap();
        since.retain(|c| c.0 > n);
        self.rows.store(rows + since.iter().map(|c| c.1).sum::<u64>(), Ordering::Relaxed);
    }
}

pub struct Sequencer {
    tx: mpsc::Sender<Arrival>,
    pub commit_ms: Arc<Mutex<Vec<f64>>>, // catalog commit latencies, for /stats
    held: Held,
    paused: Held,
    alone: Held, // (the tables a keyed write's leader lands rows in itself, `Sequencer::alone`: its flushes are made under them)
    ended: Arc<tokio::sync::Notify>, // (a pause, whose flushes wait in the sequencer's loop: `Hold::waiting`)
    tiering: Arc<std::sync::atomic::AtomicUsize>, // (tiering rounds holding the lake's lock: `Pace`)
    backlog: Option<u64>, // (`Pace::rows`: `behind`, `paced`)
    awaited: Arc<std::sync::atomic::AtomicUsize>, // (those who wait for the flushes left: no pause holds them up, `settled`)
    left: Arc<crate::lake_lock::Left>, // the flushes whose asker went away before they were committed (`settled`)
}

/// Backpressure (`serve --backlog`): while more than `rows` rows wait in the log to be tiered,
/// commits pause, so writers slow to what tiering sustains instead of memory growing. A small write goes on a quarter further
/// (`line`). The pause can't hold back a write that has the lake's lock, as tiering needs it: an append waits before it takes the
/// lock (`Sequencer::paced`), and past the small writes' line tiering takes the lock for its folds, so that any other such write
/// waits too (`Sequencer::behind`).
pub struct Pace {
    pub rows: u64,
    pub lock: Arc<crate::lake_lock::LakeLock>, // the lake's, which tiering takes (`App::tier_step`)
}

/// The rows that may wait in the log, `--backlog` of them being `most`, as a write of `rows` rows goes in: a quarter more for a small
/// one, of a hundredth of `most` or fewer. A load fills the log up to the line, and the small write that came next crossed it and
/// waited for all the load's folds: 3 s for 77,000 rows (invariant 576, ADR-119).
fn line(most: u64, rows: u64) -> u64 { if rows <= most / 100 { most + most / 4 } else { most } }

/// One more of what a counter counts, while kept: a tiering round that holds the lake's lock (`Sequencer::tiering`), or one
/// who waits for the flushes left (`Sequencer::settled`).
pub struct Counted(Arc<std::sync::atomic::AtomicUsize>);

impl Counted {
    fn on(of: &Arc<std::sync::atomic::AtomicUsize>) -> Counted {
        of.fetch_add(1, Ordering::Relaxed);
        Counted(of.clone())
    }
}

impl Drop for Counted {
    fn drop(&mut self) { self.0.fetch_sub(1, Ordering::Relaxed); }
}

/// The tables whose appends wait, while their entries move (`Sequencer::hold`) or their rows are read (`Sequencer::pause`),
/// each with how many holds name it.
pub type Held = Arc<Mutex<HashMap<String, usize>>>;

/// While kept, a flush with rows for these tables goes back to its node, which sends it again (`Sequencer::hold`), or waits
/// here in its place (`Sequencer::pause`). Taken by whoever holds the lake's lock, or a turn of it: a flush made under it too
/// (`Flush::checked`) goes through.
pub struct Hold {
    held: Held,
    tables: Vec<String>,
    waiting: Option<Arc<tokio::sync::Notify>>, // (a pause's: rung as it ends, for the flushes that wait here)
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut held = self.held.lock().unwrap();
        for t in &self.tables {
            if let Some(n) = held.get_mut(t) {
                *n -= 1;
                if *n == 0 {
                    held.remove(t);
                }
            }
        }
        drop(held);
        if let Some(waiting) = &self.waiting {
            waiting.notify_one();
        }
    }
}

/// A flush in the sequencer's queue, and where its answer goes.
type Arrival = (Flush, oneshot::Sender<Outcome>);

/// `batch` in two, each in the order it came: the flushes that may go in now, and those that wait for a pause to end, with rows
/// for a table of `paused` or for one a flush waiting before them writes, so what a node or a door sent first is in first. A
/// flush made under the lake's lock never waits: the lock, and its rows' own, order it among the others (`LakeLock::turn`).
/// A flush landed alone (`Flush::alone`) waits only for a pause: the hold it was made under is its own. The others wait for
/// both holds, as they wait for a pause alone.
fn parted(batch: Vec<Arrival>, paused: &Mutex<HashMap<String, usize>>, alone: &Mutex<HashMap<String, usize>>) -> (Vec<Arrival>, Vec<Arrival>) {
    let paused: std::collections::HashSet<String> = paused.lock().unwrap().keys().cloned().collect();
    let alone: std::collections::HashSet<String> = alone.lock().unwrap().keys().cloned().collect();
    if paused.is_empty() && alone.is_empty() {
        return (batch, vec![]);
    }
    let mut behind: std::collections::HashSet<String> = paused.iter().chain(alone.iter()).cloned().collect();
    batch.into_iter().partition(|(f, _)| {
        let writes = || f.parts.iter().filter(|p| p.rows > 0).map(|p| &p.table);
        let goes = f.checked || match f.alone {
            true => !writes().any(|t| paused.contains(t)),
            false => !writes().any(|t| behind.contains(t)),
        };
        if !goes {
            behind.extend(writes().cloned());
        }
        goes
    })
}

impl Sequencer {
    /// `pace`: backpressure, if any.
    pub async fn start(lake: Arc<Lake>, pace: Option<Pace>) -> Result<Arc<Sequencer>> {
        let backlog = pace.as_ref().map(|p| p.rows);
        let mut next: u64 = lake.cat.get("n").await?.unwrap_or(1);
        // Row ids' blocks (ADR-029 §11): a counter of their own, which starts above every commit
        // number (the blocks before it had), and moves only as blocks are taken.
        // (one that a sequencer before this one left waiting for a write is newer: `Catalog::along`)
        let waits = lake.cat.waits_along("b").map(|b| serde_json::from_slice(&b)).transpose()?;
        let mut block: u64 = waits.or(lake.cat.get("b").await?).unwrap_or(next);
        for h in hooks() {
            (h.led)(&lake); // (the views as this leader finds them)
        }
        {
            // (each table's rows after its own mark, in one pass over the log: an idle table's mark stays, `tier::expire`)
            // Of each entry only its mark (`TableMeta::tiered`): a whole entry's parse, at 100,000 tables, was most of the count.
            #[derive(Deserialize)]
            struct Mark {
                tiered: u64,
            }
            let entries = lake.cat.scan_raw("t/", "t0").await?;
            let marks = entries.iter().map(|(k, v)| Ok((&k[2..], serde_json::from_slice::<Mark>(v)?.tiered))).collect::<Result<BTreeMap<&str, u64>>>()?;
            let from = marks.values().copied().min().unwrap_or(u64::MAX - 1);
            let rows: u64 = waiting(&lake, from, None, |t| Some(marks.get(t).copied().unwrap_or(u64::MAX))).await?.values().sum();
            lake.backlog.passed(next - 1, rows);
        }
        lake.node.trace("the log's backlog counted");
        let (tx, mut rx) = mpsc::channel::<Arrival>(10_000);
        let commit_ms = Arc::new(Mutex::new(vec![]));
        let ms = commit_ms.clone();
        let (me, held, tiering) = (lake.clone(), Held::default(), Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        let awaited = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (paused, alone, ended) = (Held::default(), Held::default(), Arc::new(tokio::sync::Notify::new()));
        let (holds, tiers, asked, pauses, alones, pause_ends) = (held.clone(), tiering.clone(), awaited.clone(), paused.clone(), alone.clone(), ended.clone());
        let mut producers = Producers::start(&lake, now_ms).await?;
        let node = lake.node.clone();
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let mut sequences = crate::sequencer::Held::default(); // (the counters it moved: it alone writes them)
            let mut written = Written { since: next, ..Default::default() };
            let in_flight = Arc::new(tokio::sync::Semaphore::new(COMMITS_IN_FLIGHT));
            let disk = (!lake.url.contains("://")).then(|| std::path::PathBuf::from(&lake.url)); // (a lake on local disk)
            let mut waiting: Vec<Arrival> = vec![]; // (the flushes a pause keeps here, `parted`)
            loop {
                // (the marks' upkeep when it has work, between commits: on time while writes are idle too)
                let expiries = || lake.cat.tallies().is_none_or(|t| t.1 > 0);
                // (the next flush; none when a pause ended first, or the marks' upkeep is due; the outer None: closed)
                let arrives = async {
                    tokio::select! {
                        _ = pause_ends.notified(), if !waiting.is_empty() => Some(None),
                        f = rx.recv() => f.map(Some),
                    }
                };
                let first = match producers.wait(producers.now(), expiries()) {
                    Some(ms) => tokio::time::timeout(Duration::from_millis(ms), arrives).await.unwrap_or(Some(None)),
                    None => arrives.await,
                };
                let Some(first) = first else { break }; // (closed)
                if producers.due(producers.now(), expiries()) {
                    match tend(&lake, &mut producers).await {
                        Ok(tended) => tended.into_iter().for_each(crate::lake_lock::Answer::unawaited),
                        Err(e) => return crate::store::unsure("the sequencer", &e, &*lake.node.life),
                    }
                }
                if first.is_none() && waiting.is_empty() {
                    continue;
                }
                let waited = Instant::now();
                let slot = in_flight.clone().acquire_owned().await.expect("never closed");
                lake.cat.stage("slot", waited); // (COMMITS_IN_FLIGHT not yet durable: `PONDRA_TRACE_COMMIT`)
                // Backpressure: wait while tiering can catch up, the lake's lock free (tiering takes it)
                // or held by tiering. Whoever else holds it (a change, a file commit, a view's fill, a
                // rename's hold) may be waiting for this very round, and tiering for them. So may whoever takes the lock, a
                // tiering round too, for the flushes left (`settled`).
                let tiering_can = |p: &Pace| asked.load(Ordering::Relaxed) == 0 && (tiers.load(Ordering::Relaxed) > 0 || p.lock.try_lock().is_ok());
                // Everything that queued up during the previous commit goes into this one, after the flushes a pause kept.
                let mut batch = std::mem::take(&mut waiting);
                batch.extend(first);
                loop {
                    batch.extend(std::iter::from_fn(|| rx.try_recv().ok()));
                    let rows = batch.iter().map(|(f, _)| f.rows()).max().unwrap_or(0); // (a big one among them waits for all: they go in the order they came)
                    if !pace.as_ref().is_some_and(|p| lake.backlog.rows() > line(p.rows, rows) && tiering_can(p)) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                // …and for the room the lake's upkeep needs on its disk (`store::short_of_room`), while it can take the lock
                // likewise: what waited for this round with the lock held kept the upkeep from ever making room.
                let short = || disk.as_deref().and_then(crate::store::short_of_room).filter(|_| pace.as_ref().is_none_or(&tiering_can));
                if let Some((free, keep)) = short() {
                    eprintln!("writes wait: the lake's disk has {} MB free, under the {} MB its upkeep keeps", free >> 20, keep >> 20);
                    while short().is_some() {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    eprintln!("writes go on: room on the lake's disk again, or the lake's lock is held for them");
                }
                (batch, waiting) = parted(batch, &pauses, &alones);
                if batch.is_empty() {
                    continue;
                }
                if let Err(e) = commit(&lake, &mut next, &mut block, &mut producers, &mut sequences, &holds, &mut written, batch, &ms, slot).await {
                    return crate::store::unsure("the sequencer", &e, &*lake.node.life);
                }
            }
        });
        let seq = Arc::new(Sequencer { tx, commit_ms, held, paused, alone, ended, tiering, backlog, awaited, left: Default::default() });
        let _ = me.to.set(To::Local(seq.clone())); // (where this process's own sequence values come from)
        Ok(seq)
    }

    pub async fn submit(&self, f: Flush) -> Result<Outcome> { self.enqueue(f).await?.outcome().await }

    /// A commit number of its own and its time, here (no block of ids: `block`).
    pub async fn number(&self) -> Result<Reserved> { reserved(self.submit(Flush { reserve: 1, ..Default::default() }).await?) }

    /// A block of row ids for rows this process stamps and commits itself: answered with no commit (`Flush::own`). Its ids stay
    /// with this lake as this process opened it (`Lake::ids`), which leads for as long as it lives and never sends a leader a row
    /// (`Lake::to` is set once): a process that lost the lead opens the lake again.
    pub async fn block(&self) -> Result<u64> { Ok(reserved(self.submit(Flush { block: true, own: true, ..Default::default() }).await?)?.block) }

    /// Hold `tables`' appends while a DDL moves their entries (`ddl::still`): from now on a flush with
    /// rows for one goes back to its node, which sends it again, until the hold is dropped (a flush's rows derived for a held
    /// table go back too: step 1 of `commit`). Answered once every flush sequenced before it is committed, so nothing more for
    /// them is on its way.
    pub async fn hold(&self, tables: &[String]) -> Result<Hold> { self.held_in(&self.held, tables, None).await }

    /// Hold `tables`' appends while a change or a COMMIT is checked against their rows (`Flush::read`): from now on a flush with
    /// rows for one, which no lock orders, waits here until the pause is dropped, and then goes in before those that came after
    /// it. Their entries stay as they are, so it needn't be packed again. Answered as `hold` is. A flush landed alone (`alone`) waits
    /// for it too, as the flushes after it do; no other hold stops one.
    pub async fn pause(&self, tables: &[String]) -> Result<Hold> { self.held_in(&self.paused, tables, Some(self.ended.clone())).await }

    /// Hold `tables`' appends while a keyed write's leader lands its rows itself (`constraints::landed_alone`): from now on the
    /// ordinary flushes with rows for one wait here, and the flushes made under this hold (`Flush::alone`) go in as a pause lets them
    /// (`parted`). Answered as `hold` is.
    pub async fn alone(&self, tables: &[String]) -> Result<Hold> { self.held_in(&self.alone, tables, Some(self.ended.clone())).await }

    async fn held_in(&self, held: &Held, tables: &[String], waiting: Option<Arc<tokio::sync::Notify>>) -> Result<Hold> {
        let hold = Hold { held: held.clone(), tables: tables.to_vec(), waiting };
        {
            let mut held = held.lock().unwrap();
            tables.iter().for_each(|t| *held.entry(t.clone()).or_default() += 1);
        }
        self.barrier().await?;
        Ok(hold)
    }

    /// Do more rows wait in the log to be tiered than a write of `rows` rows may go in beside (`Pace`)?
    pub fn behind(&self, lake: &Lake, rows: u64) -> bool { self.backlog.is_some_and(|most| lake.backlog.rows() > line(most, rows)) }

    /// Waits while tiering is `behind` for a write of `rows` rows: an append's, before it takes the lake's lock, under which the
    /// sequencer's own pause lets it by.
    pub async fn paced(&self, lake: &Lake, rows: u64) {
        while self.behind(lake, rows) && !self.tx.is_closed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Answered once every flush sequenced before it is committed. (Alone, it writes no commit of its own: a RENAME or DROP
    /// made two, 11-30 dbt bench.)
    async fn barrier(&self) -> Result<()> {
        match self.submit(Flush::default()).await? {
            Outcome::Refused(e) => Err(anyhow!("{e}")),
            _ => Ok(()),
        }
    }

    /// The flushes whose asker went away before they were committed are committed, or made nothing (`lake_lock::Left`), but for
    /// a loading door's that waits for a pause, which goes in as that ends (`pause`). At once when there are none, as there
    /// nearly always are.
    pub async fn settled(&self) {
        let landed = async {
            let _awaited = Counted::on(&self.awaited);
            self.barrier().await.is_ok()
        };
        self.left.settle(landed).await
    }

    #[cfg(test)]
    pub(crate) fn left_unseen(&self) -> u64 { self.left.unseen() }

    /// Kept by a tiering round while it holds the lake's lock: commits paused by backpressure stay
    /// paused, as it is what lets them go.
    pub fn tiering(&self) -> Counted { Counted::on(&self.tiering) }

    /// Queue a flush; its outcome comes once it's committed.
    pub async fn enqueue(&self, f: Flush) -> Result<Queued> {
        let (reply, said) = oneshot::channel();
        let place = self.tx.reserve().await.map_err(|_| anyhow!("sequencer stopped"))?;
        let producer = f.producer();
        let way = f.answered_for().then(crate::landing::under_way).transpose()?;
        place.send((f, reply)); // (once queued, it lands whoever waits for it)
        Ok(Queued { reply: self.left.answer(said).on_its_way(way.unwrap_or_default()), producer })
    }
}

/// A flush in the sequencer's queue (`Sequencer::enqueue`).
pub struct Queued {
    reply: Answer<Outcome>,
    producer: Option<String>,
}

impl Queued {
    /// Nobody waits for its answer: it is let go, and its flush goes on as any other (`answer_flush`).
    pub fn unawaited(self) { self.reply.unawaited() }

    /// What its commit made of it. None came when the sequencer failed as it committed, and the flush may be in the lake: the
    /// error is what its producer hears of an answer lost, as a write sent to another node is told (`ask_leader`).
    pub async fn outcome(self) -> Result<Outcome> {
        self.reply.await.map_err(|_| match self.producer {
            Some(producer) => Refusal { why: "the sequencer stopped before it answered".into(), lost: true }.told(&producer),
            None => anyhow!("the sequencer stopped before it answered"),
        })
    }
}

/// What the log keeps for a lake between its commits (`Lake::log`).
pub struct Kept {
    /// Producers whose progress left the catalog (a view dropped: `emit:`, `join:`, `fill:`): the lake's sequencer forgets
    /// what it remembered of them, so a view made again under the name starts over (`forget_producers`).
    pub forgotten: std::sync::Mutex<Vec<String>>,
    /// Tables renamed (old, new) and their `$deleted` tables, since the sequencer's last commit: its written marks move with
    /// them (`tables_renamed`).
    renamed: std::sync::Mutex<Vec<(String, String)>>,
    /// A flush this lake's node sent its leader that the leader didn't take (the connection refused or closed: a drained
    /// leader's door is closing, and it steps down a moment later). Its follow loop (`cluster.rs`) asks it again at once, then
    /// every tenth of a second (`To::outcome`, `send`).
    pub untaken: Arc<tokio::sync::Notify>,
    /// The copies of a write its ack waits for now, the leader's among them (1: the bucket's alone; 0: none said yet, the
    /// mode's own, `Ack`): its leader's commits say it (`acked_on`), a follower's beats (`Ack::copies_with` the lake's live
    /// nodes, `Cluster::follow`). What its flushes pack for (`inline_bytes`), and what `SHOW ack` and `/stats` say.
    copies: Arc<std::sync::atomic::AtomicUsize>,
    /// Its node's acks, as the node was given them (`Ack::given`).
    ack: crate::replica::Ack,
    /// Set as its node stops, when it follows a leader in a bucket (`Node::stop`): from then its own lines go to the leader as
    /// `later` (`later_ok`), since their commit is the bucket's and nothing waits for them.
    pub leaving: std::sync::atomic::AtomicBool,
}

impl Kept {
    /// What a lake whose node acks as `ack` keeps: nothing yet.
    pub fn of(ack: crate::replica::Ack) -> Kept {
        Kept { forgotten: Default::default(), renamed: Default::default(), untaken: Default::default(), copies: Default::default(), ack, leaving: Default::default() }
    }

    /// Its node's acks (`--ack`, `PONDRA_REPLICAS`).
    pub fn ack(&self) -> crate::replica::Ack { self.ack }

    /// The copies of a write its ack waits for now (1: the bucket's alone).
    pub fn copies(&self) -> usize {
        match self.copies.load(Ordering::Relaxed) {
            0 => self.ack.copies_with(1),
            n => n,
        }
    }

    /// Leader: its commits now wait for `n` copies (the leader's own among them).
    pub(crate) fn acked_on(&self, n: usize) { self.copies.store(n, Ordering::Relaxed); }
}

/// Follower: what its beats tell it of the lake's live nodes sets the copies its leader's acks wait for (`Cluster::follow`).
pub fn heard(kept: &Kept) -> Box<dyn Fn(usize) + Send + Sync> {
    let (copies, ack) = (kept.copies.clone(), kept.ack);
    Box::new(move |nodes| copies.store(ack.copies_with(nodes), Ordering::Relaxed))
}

pub fn forget_producers(lake: &Lake, names: impl IntoIterator<Item = String>) { lake.log.forgotten.lock().unwrap().extend(names); }

/// Tables renamed (old, new: a table's `$deleted` comes as a pair of its own), as the sequencer's next commit sees them
/// (`renamed`).
pub fn tables_renamed(lake: &Lake, pairs: impl IntoIterator<Item = (String, String)>) { lake.log.renamed.lock().unwrap().extend(pairs); }

/// Each of `tables` let a key go now, as the sequencer's next commit marks it (`Written::let_go`): a row that names one, worked out
/// from a read before now, is sent back. Said as an enforced key to it is made: what went before had nothing to say so.
pub fn let_go(lake: &Lake, tables: &[String]) { tables_renamed(lake, tables.iter().map(|t| (t.clone(), t.clone()))) }

/// The family of expiry keys: `g/{due, 20 digits}/{producer}` → the seq that mark stood at when its
/// commit kept it. Due its window (`store::kept_ms`), the mark goes if its producer's seq is still that
/// one (`Producers::settle`).
pub const EXPIRY: &str = "g/";

/// The log's own records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: EXPIRY, owner: "log", holds: "when each producer's mark expires (expiry_key)" },
    crate::records::Prefix { prefix: "b", owner: "log", holds: "the next block of row ids the log hands out" },
];

/// The old marks' pass (`Producers::settle`): its state, one key.
pub const OLD_MARKS: &str = "g/~old";

/// Expiry keys and `p/` keys one commit works through, at most.
pub const PER_COMMIT: usize = 10_000;

/// The marks' upkeep (`tend`) commits once a second at most, and looks again once a minute while expiry keys exist,
/// in case one it keyed wasn't in its last read yet (the leader's copy lags the commits in flight).
const TEND_EVERY: u64 = 1_000;
pub const RECHECK: u64 = 60_000;

pub fn expiry_key(due: u64, producer: &str) -> String { format!("{EXPIRY}{due:020}/{producer}") }

/// A mark the leader commits by itself, outside the sequencer (a statement's DDL's: `write::apply_once`):
/// seq 1, with the expiry key `keyed` gives a sequenced one's, so `settle` lets it go after its window.
pub fn own_mark(producer: &str, now: u64) -> Vec<(String, Vec<u8>)> {
    let mut puts = vec![(producer_key(producer), json(&1u64))];
    let kept = kept_ms(producer, now);
    if kept > 0 {
        puts.push((expiry_key(now + kept, producer), json(&1u64)));
    }
    puts
}

/// A job id for a write that names none: `auto-` and 32 hex digits, kept for the retry window (`store::kept_ms`).
pub fn auto_job() -> String { format!("auto-{}", uuid::Uuid::new_v4().simple()) }

/// Whether `job` is one `auto_job` made, or one made from it (a statement's DDL,
/// `{job}#ddl0`, write.rs). The clients' own `auto-` ids don't start with 32 hex digits (`auto-until<S>-{producer}-{n}`, `auto-{producer}-{n}`); a
/// client that names its job as this does is answered as one made here, which only means it isn't told a resend is safe
/// (`lands_once`).
pub fn made_here(job: &str) -> bool {
    let Some(rest) = job.strip_prefix("auto-") else { return false };
    let Some((hex, after)) = rest.split_at_checked(32) else { return false }; // (a client's own name may have a letter across it)
    hex.bytes().all(|b| b.is_ascii_hexdigit()) && !after.starts_with(|c: char| c.is_alphanumeric())
}

/// Where the old marks' pass is (`OLD_MARKS`): `Cursor` at the last `p/` key it swept ("p/" before the
/// first), `Done` once none are left.
#[derive(Serialize, Deserialize)]
enum Pass {
    Cursor(String),
    Done,
}

/// What the sequencer remembers of producers: each one's last committed seq, a cache of its `p/` key
/// kept current as commits are sequenced (so it is never behind a commit still in flight), and the
/// marks' expiry (`settle`). A producer this sequencer has not committed is read from the catalog.
pub struct Producers {
    last: HashMap<String, u64>,
    started: u64,       // when this sequencer started: it expires nothing in its first retry window
    pass: Pass,
    clock: fn() -> u64, // (`now_ms`; a test's own)
    next_check: u64,    // when an expiry key it knows of is due (u64::MAX: none; 0: not looked yet)
    tended: u64,        // its last upkeep (`tend`)
    unsaved: bool,      // the pass finished with nothing to write: the next commit carries its state (`keyed`)
}

impl Producers {
    pub async fn start(lake: &Lake, clock: fn() -> u64) -> Result<Producers> {
        let pass = lake.cat.get::<Pass>(OLD_MARKS).await?.unwrap_or(Pass::Cursor("p/".into()));
        Ok(Producers { last: HashMap::new(), started: clock(), pass, clock, next_check: 0, tended: 0, unsaved: false })
    }

    fn now(&self) -> u64 { (self.clock)() }

    fn forget(&mut self, producer: &str) { self.last.remove(producer); }

    fn remember(&mut self, seqs: HashMap<String, u64>) { self.last.extend(seqs); }

    /// The seq `producer`'s mark stands at, as a commit sees it: in `pending` first (this commit's flushes
    /// so far), then what this sequencer remembers, then the catalog. The catalog comes last because the
    /// leader's copy of it lags the commits still in flight.
    async fn seq_of(&self, lake: &Lake, producer: &str, pending: &[&HashMap<String, u64>]) -> Result<u64> {
        if let Some(s) = pending.iter().find_map(|m| m.get(producer)).or(self.last.get(producer)) {
            return Ok(*s);
        }
        Ok(lake.cat.get(&producer_key(producer)).await?.unwrap_or(0))
    }

    /// What a commit does with producers' marks, `seqs` being the marks it commits (`store::kept_ms`): each gets an
    /// expiry key, due its window from now. Only those: what is due goes in an upkeep commit of its own (`settle`). The
    /// old marks' pass that found nothing has its state saved here, with the commit, once.
    fn keyed(&mut self, seqs: &HashMap<String, u64>) -> Vec<(String, Vec<u8>)> {
        let now = self.now();
        let mut puts = vec![];
        for (p, s) in seqs {
            let kept = kept_ms(p, now);
            if kept > 0 {
                puts.push((expiry_key(now + kept, p), json(s)));
                self.next_check = self.next_check.min(now + kept);
            }
        }
        if std::mem::take(&mut self.unsaved) {
            puts.push((OLD_MARKS.into(), json(&self.pass)));
        }
        puts
    }

    /// A lake that takes no commit of the sequencer's (a backup's, `frozen`): no upkeep until it starts again, and a look
    /// once a minute at most while expiry keys exist (the backup's copies of its source's).
    fn rest(&mut self) {
        (self.pass, self.next_check, self.tended, self.unsaved) = (Pass::Done, u64::MAX, self.now(), false);
    }

    /// Whether the upkeep (`tend`) has work at `now`: the old marks' pass still going, or an expiry key due (or, once a
    /// minute while any exist, maybe due), past this sequencer's first retry window. Once a second at most.
    fn due(&self, now: u64, expiries: bool) -> bool {
        self.wait(now, expiries) == Some(0)
    }

    /// How long until the upkeep has work (`due`), as far as this sequencer knows: None, none it knows of.
    pub fn wait(&self, now: u64, expiries: bool) -> Option<u64> {
        let open = self.started + retry_ms(); // (nothing expires before)
        let at = match self.pass {
            Pass::Cursor(_) => Some(now),
            Pass::Done => {
                let keyed = (self.next_check < u64::MAX).then_some(self.next_check);
                let maybe = expiries.then_some(self.tended + RECHECK);
                keyed.into_iter().chain(maybe).min().map(|at| at.max(open))
            }
        }?;
        Some(at.max(self.tended + TEND_EVERY).saturating_sub(now))
    }

    /// The upkeep's work on producers' marks (`tend`):
    /// 1. the expiry keys that are due go, oldest first, at most PER_COMMIT; the mark goes with its key if
    ///    its producer's seq is still the one the key holds. A later commit of the producer moved the seq on
    ///    and wrote a key of its own, which goes at its own time. A sequencer expires nothing in its first
    ///    retry window: a resend may still reach a new leader whose clock differs. A mark can have two keys
    ///    with one seq (the pass below keys a mark the new code keyed already): the first takes the mark, the
    ///    second finds it gone, and goes by itself. The one case where a key outlives its mark's seq is a
    ///    resend past its window that the mark is taken as new for: that seq can then match a key the pass
    ///    made later, so the mark goes at the pass key's time. Only a resend past its window reaches it.
    /// 2. the old marks' pass: the next PER_COMMIT `p/` keys after the cursor get an expiry key due their
    ///    window from now, so marks from before this code expire by the same rule. The cursor goes in the
    ///    same commit, and a new sequencer resumes from it. A pass that found no key and has nothing else to
    ///    write leaves its state to the next commit (`keyed`): a lake nobody writes to gets no commit of the
    ///    sequencer's (`backup::own`: a backup's first run takes a place that holds only a new lake's keys).
    /// Returns the puts, and the keys to delete.
    async fn settle(&mut self, lake: &Lake) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
        let now = self.now();
        let seqs = &HashMap::new(); // (an upkeep commit commits no marks of its own)
        let (mut puts, mut dropped) = (vec![], vec![]);
        self.tended = now;
        if now >= self.started + retry_ms() {
            let due = lake.cat.scan_first(EXPIRY, &format!("{EXPIRY}{:020}", now + 1), PER_COMMIT).await?;
            // (when it looks next: right away if more are due, else at the first one left, one record read)
            self.next_check = match due.len() == PER_COMMIT {
                true => now,
                false => match lake.cat.scan_first(&format!("{EXPIRY}{:020}", now + 1), "g/~", 1).await?.first() {
                    Some((key, _)) => key[EXPIRY.len()..EXPIRY.len() + 20].parse()?,
                    None => u64::MAX,
                },
            };
            let mut going = HashSet::new(); // (producers whose mark this commit deletes: once each)
            for (key, value) in due {
                let seq: u64 = serde_json::from_slice(&value)?;
                let (_, producer) = key[EXPIRY.len()..].split_once('/').ok_or_else(|| anyhow!("an expiry key without a producer: {key}"))?;
                dropped.push(key.clone());
                if seqs.contains_key(producer) || self.seq_of(lake, producer, &[seqs]).await? != seq || !going.insert(producer.to_string()) {
                    continue;
                }
                dropped.push(producer_key(producer));
                self.last.remove(producer);
            }
        }
        let after = match &self.pass {
            Pass::Cursor(after) => after.clone(),
            Pass::Done => return Ok((puts, dropped)),
        };
        let page = lake.cat.scan_first(&format!("{after}\0"), "p0", PER_COMMIT).await?;
        for (key, _) in &page {
            let producer = &key[2..];
            let kept = kept_ms(producer, now);
            if kept == 0 || seqs.contains_key(producer) {
                continue;
            }
            let seq = self.seq_of(lake, producer, &[seqs]).await?;
            if seq > 0 {
                puts.push((expiry_key(now + kept, producer), json(&seq)));
            }
        }
        self.pass = match page.last() {
            Some((last, _)) if page.len() == PER_COMMIT => Pass::Cursor(last.clone()),
            _ => Pass::Done,
        };
        match page.is_empty() && puts.is_empty() && dropped.is_empty() {
            true => self.unsaved = true,
            false => puts.push((OLD_MARKS.into(), json(&self.pass))),
        }
        Ok((puts, dropped))
    }
}

/// The marks' upkeep (`Producers::settle`), in a quiet commit of its own between the sequencer's commits: a user's commit
/// carries only its own marks, where it carried other producers' expiries too, up to PER_COMMIT of them (141 reads and
/// 267 writes in one INSERT's commit after 100,000 tables were made: step 5, piece 10g).
/// Returns what fires once its commit is (None: nothing to write); the sequencer doesn't wait for it.
pub async fn tend(lake: &Lake, producers: &mut Producers) -> Result<Option<Answer<()>>> {
    if crate::frozen::frozen(lake) {
        producers.rest(); // (a backup takes none of its sequencer's commits: `commit`)
        return Ok(None);
    }
    let (mut puts, dropped) = producers.settle(lake).await?;
    if puts.is_empty() && dropped.is_empty() {
        return Ok(None);
    }
    puts.push((crate::store::QUIET.into(), json(&true))); // (no read sees a producer's mark go: remembered answers stay)
    let durable = lake.cat.write(puts, &dropped).await?; // (in the order of the commits around it, as theirs)
    forget_producers(lake, dropped.iter().filter_map(|k| k.strip_prefix("p/job:").map(|j| format!("job:{j}"))));
    Ok(Some(durable))
}

/// Whether rows came into `table` after the commit a keyed write looked its keys up as of (`Looked::at`), so the keys must be
/// looked up again. A write that held no key lock (`unlocked`) meets any rows of the table. One under a lock meets only rows
/// that held none: the locks order the rest. Before this leader's first commit, what came is not known: it meets. This
/// commit's earlier parts count (`touched`, `wide`), and the flush's own parts before this one (`here`, `here_wide`).
fn met(looked: &Looked, table: &str, written: &Written, touched: &HashSet<String>, wide: &HashSet<String>, here: &HashSet<&str>, here_wide: &HashSet<&str>) -> bool {
    if looked.at + 1 < written.since {
        return true;
    }
    let after = |m: &HashMap<String, u64>| m.get(table).is_some_and(|n| *n > looked.at);
    if looked.unlocked {
        return after(&written.tables) || touched.contains(table) || here.contains(table);
    }
    after(&written.wide) || wide.contains(table) || here_wide.contains(table)
}

/// The sequencer's commits, counted: those it wrote (`issued`), and, shared with their acks, the last whose acks went out
/// and the barriers waiting for one (`Flush::barrier`).
#[derive(Default)]
pub struct Written {
    issued: u64,
    acked: Arc<Mutex<Acked>>,
    /// Each table's last commit with rows or files for it, since `since` (this leader's first): what a flush whose views
    /// read a table it doesn't carry was packed before (`Owes::joins`, M18b2).
    tables: HashMap<String, u64>,
    /// Each table's last commit with rows no lock of the leader's ordered (a loading door's: `Flush::checked` is false, and
    /// `Landing::orders` too), since `since`: what a change or a COMMIT's checks may have missed (`Flush::read`).
    loaded: HashMap<String, u64>,
    /// Each table's last commit that took a key away, since `since`: a part that read a key of it before is sent back.
    let_go: HashMap<String, u64>,
    /// Each table's last commit with rows no key lock held (a write over `LOCK_MAX` rows, `Looked::unlocked`), since `since`:
    /// what a keyed write looked up as of before it must meet (`met`).
    wide: HashMap<String, u64>,
    since: u64,
}

/// The owners of the row locks that a commit's rows were changed under: their locks last until it is in, or never will be, however long the
/// bucket takes. One whose lease ran out meanwhile went to the next writer, which read the row as it was before and wrote over this one.
struct Landing {
    lake: Arc<Lake>,
    owners: Vec<String>,
}

impl Landing {
    /// Do row locks that this leader keeps order `p`'s rows? Asked of the leader's own book: one granted by a leader before it is in none.
    fn orders(&mut self, p: &Part) -> bool {
        let Some(owner) = &p.locked else { return false };
        let orders = checks(|c| c.lands).is_ok_and(|lands| lands(&self.lake, owner, &p.table));
        if orders {
            self.owners.push(owner.clone());
        }
        orders
    }
}

impl Drop for Landing {
    fn drop(&mut self) {
        if let (false, Ok(landed)) = (self.owners.is_empty(), checks(|c| c.landed)) {
            landed(&self.lake, &self.owners);
        }
    }
}

/// The last commit whose acks went out, and the barriers each waiting for a commit to (the commit, its answer).
#[derive(Default)]
struct Acked {
    upto: u64,
    barriers: Vec<(u64, oneshot::Sender<Outcome>)>,
    /// The entries that commits on their way make or change (`Flush::defined`), each with its commit (`issued`): the catalog answers
    /// with what is committed alone, and rows sequenced after one are held to it (`Part::outdated`), or a row that never met a key
    /// a COMMIT just made went in behind it. Each commit lets go of its own as it ends, in the catalog or not, before anyone hears
    /// of it: who changes that entry next writes the catalog alone.
    coming: HashMap<String, (u64, Arc<TableMeta>)>,
}

/// A segment's authors as its parts are added (`Segment::authors`, `by`): each author once, in the order first named,
/// and each part's place beside its table's parts.
#[derive(Default)]
struct Authors { places: HashMap<By, u32>, by: BTreeMap<String, Vec<Option<u32>>> }

impl Authors {
    /// Its place in the list, added if new; None for none, or past u32's places (then the part names no one).
    fn place(&mut self, by: Option<&By>) -> Option<u32> {
        let by = by?;
        if let Some(at) = self.places.get(by) {
            return Some(*at);
        }
        let at = u32::try_from(self.places.len()).ok()?;
        self.places.insert(by.clone(), at);
        Some(at)
    }
    /// One more part of `table`, beside the one just pushed onto the segment's `parts[table]`.
    fn part(&mut self, table: &str, by: Option<&By>) {
        let at = self.place(by);
        match self.by.get_mut(table) {
            Some(v) => v.push(at),
            None => {
                self.by.insert(table.to_string(), vec![at]);
            }
        }
    }
    /// The two fields: the authors in the order they were first named (parts, then files), and each table's places.
    /// Both empty when no part or file said who made it (a table of only None is left out).
    fn fields(mut self) -> (Vec<By>, BTreeMap<String, Vec<Option<u32>>>) {
        self.by.retain(|_, v| v.iter().any(Option::is_some));
        let mut list: Vec<(u32, By)> = self.places.into_iter().map(|(by, at)| (at, by)).collect();
        list.order_by_key(|x| x.0);
        (list.into_iter().map(|x| x.1).collect(), self.by)
    }
}

/// A batch's inline flushes, which go into one segment: their bytes, its parts, and who made each.
#[derive(Default)]
struct Inline {
    data: Vec<u8>,
    parts: BTreeMap<String, Vec<(u64, u64, u64)>>,
    authors: Authors,
}

impl Inline {
    /// Their segment as the commit's next, `*next` its number, which the acks waiting for it (`u64::MAX`) take. None: no rows.
    fn seal(&mut self, next: &mut u64, puts: &mut Vec<(String, Vec<u8>)>, replies: &mut [(oneshot::Sender<Outcome>, Outcome)]) {
        if self.parts.is_empty() {
            return;
        }
        let Inline { data, parts, authors } = std::mem::take(self);
        let seg = *next;
        *next += span(&parts, &BTreeMap::new());
        puts.push((data_key(seg), data));
        let (authors, by) = authors.fields();
        puts.push((seg_key(seg), json(&Segment { path: String::new(), parts, ts_ms: now_ms(), files: BTreeMap::new(), authors, by })));
        for (_, o) in replies.iter_mut() {
            if let Outcome::Acks(acks) = o {
                acks.iter_mut().filter(|a| a.seg == u64::MAX).for_each(|a| a.seg = seg);
            }
        }
    }
}

/// Sequence a batch of flushes and write them as one catalog commit. Without waiting for it to
/// be committed, the next batch can follow; acks go out once this one is.
#[allow(clippy::too_many_arguments)]
pub async fn commit(lake: &Arc<Lake>, next: &mut u64, block: &mut u64, producers: &mut Producers, sequences: &mut crate::sequencer::Held, held: &Held, written: &mut Written, mut batch: Vec<(Flush, oneshot::Sender<Outcome>)>, ms: &Arc<Mutex<Vec<f64>>>, slot: tokio::sync::OwnedSemaphorePermit) -> Result<()> {
    let start = Instant::now();
    if crate::frozen::frozen(lake) {
        // (a backup takes no rows, blocks or sequences' values: only its runs write it, ADR-070)
        let why = format!("{:#}", crate::frozen::refused(Some(&lake.url)));
        for (_, reply) in batch {
            let _ = reply.send(Outcome::Refused(why.clone()));
        }
        return Ok(());
    }
    if batch.iter().any(|(f, _)| f.own) {
        // (this process's own blocks, handed out here. A row that has one of their ids is in a later write of this catalog, which
        // takes the counter's move along or comes after the one that did; no row has one if this process ends before that)
        let (own, others): (Vec<_>, Vec<_>) = batch.into_iter().partition(|(f, _)| f.own);
        for (_, reply) in own {
            let taken = *block;
            *block += 1;
            lake.cat.along("b", json(block));
            let _ = reply.send(Outcome::Acks(vec![Ack { block: taken, ..Default::default() }]));
        }
        if others.is_empty() {
            return Ok(());
        }
        batch = others;
    }
    if batch.iter().all(|(f, _)| f.barrier()) {
        // (nothing to write: answered once the last commit before it is, whose ack comes after every one before it; its
        // acks answer it, or it is answered now if they went out already)
        let mut acked = written.acked.lock().unwrap();
        for (_, reply) in batch {
            match acked.upto >= written.issued {
                true => drop(reply.send(Outcome::Acks(vec![]))),
                false => acked.barriers.push((written.issued, reply)),
            }
        }
        return Ok(());
    }
    // A change of a table's entry whose asker went away, and with it its hold on the table's appends, is in first, so these
    // read the entry as it left it (invariant 531). The holds as they were before that look count too: one let go since may
    // have left its change behind it, which the next commit waits for.
    let was_held = held.lock().unwrap().clone();
    lake.cat.settled().await;
    written.issued += 1;
    let (this, acked) = (written.issued, written.acked.clone());
    let mut made: HashMap<String, Arc<TableMeta>> = HashMap::new(); // (the entries this commit's own flushes make: `coming`, once it is on its way)
    let (mut puts, mut seqs, mut replies) = (vec![], HashMap::<String, u64>::new(), vec![]);
    let mut lost: Vec<String> = vec![]; // (keys the filings of this commit delete: `Filing::gone`)
    let mut inline = Inline::default(); // (the inline flushes: one segment, but for the tables an object flush writes too, step 4)
    for p in std::mem::take(&mut *lake.log.forgotten.lock().unwrap()) {
        producers.forget(&p);
    }
    // (a table renamed: its written mark goes to its new name too, copied and not moved. A flush packed before the rename, for a
    // view that now joins or follows the new name, must still be found stale (`since`), whichever of this and `views::forget` the
    // sequencer sees first)
    let renamed = std::mem::take(&mut *lake.log.renamed.lock().unwrap());
    let moved = !renamed.is_empty();
    for (f, t) in renamed {
        if let Some(&at) = written.tables.get(&f) {
            let e = written.tables.entry(t.clone()).or_default();
            *e = (*e).max(at);
        }
        if let Some(&at) = written.wide.get(&f) {
            let e = written.wide.entry(t).or_default();
            *e = (*e).max(at);
        }
        written.let_go.insert(f, *next); // (a part that looked under the old name says nothing of what the new name lets go)
    }
    *next += u64::from(moved); // (a number of its own, as a swap's: without it the same rows would come back until something else is written)
    let (mut owes, blocks) = (vec![], *block);
    let mut changes = vec![]; // (the hooks' changes to records they keep in part, in the write order: `Catalog::write_with`)
    for h in hooks() {
        let (owed, put, change) = (h.commit)(lake, *next).await?; // (views made since: their filling ends before this commit)
        owes.push(owed);
        puts.extend(put);
        changes.extend(change);
    }
    let mut touched = std::collections::HashSet::new(); // (the tables this commit writes: `Written::tables`)
    let mut loaded = std::collections::HashSet::new(); // (those it writes rows into that no lock ordered: `Written::loaded`)
    let mut let_go = std::collections::HashSet::new(); // (the tables this commit's flushes take keys away from: `Written::let_go`)
    let mut wide = std::collections::HashSet::new(); // (those it writes unlocked keyed rows into: `Written::wide`)
    let mut takes = None; // (only numbers taken, sequences' blocks, row ids' blocks, a bulk write's commit: a commit no read sees)
    let mut landing = Landing { lake: lake.clone(), owners: vec![] };
    for (mut f, reply) in batch {
        if let Some(op) = f.sequence.take() {
            takes = Some(takes.unwrap_or(true) && matches!(op, crate::sequencer::Op::Take { .. }));
            replies.push((reply, sequences.apply(lake, op, *next).await?)); // (answered once this commit is durable)
            *next += 1; // (a number of its own, as a reserve's: a node tells a block from before a change by it)
            continue;
        }
        if f.reserve > 0 || f.block || f.blocks > 0 {
            // (numbers no segment will take: gaps in the log's sequence, which nothing minds; never so many that the commit
            // numbers would pass what a `_version` holds (i64), or wrap and be used again: audit 11-01 H3)
            let (Some(after), Some(blocks)) = (next.checked_add(f.reserve).filter(|n| *n <= i64::MAX as u64), block.checked_add(f.block as u64).and_then(|b| b.checked_add(f.blocks)).filter(|b| *b <= i64::MAX as u64)) else {
                replies.push((reply, Outcome::Refused(format!("a flush may not reserve {} numbers and {} blocks past {} and {}", f.reserve, f.blocks, *next, *block))));
                continue;
            };
            takes = Some(takes.unwrap_or(true));
            let ack = Ack { seg: *next, ms: now_ms(), block: *block, ..Default::default() };
            (*next, *block) = (after, blocks);
            replies.push((reply, Outcome::Acks(vec![ack])));
            continue;
        }
        // 0. A flush packed with other views than the ones its tables have now goes back to be
        // packed again (each hook's `Owes`).
        let derived: std::collections::HashSet<&str> = f.parts.iter().filter(|p| p.src.is_none()).map(|p| p.table.as_str()).collect();
        let filed = f.filed.iter().filter(|x| !x.added.is_empty() || !x.removed.is_empty() || !x.deleted.is_empty()).map(|x| x.table.as_str()); // (a file commit's rows: its views derived theirs too)
        // (a view's own rows are owed to the views that follow it: a flow, ADR-036 §1)
        let mut stale = derived.iter().any(|t| !owes.iter().any(|o| o.derives(t)));
        // (made by the views as they are, not by one dropped and made again or swapped since: the new one has the name, maybe the
        // columns, and other rows. Only the views its rows feed: others come and go while a big flush is packed)
        stale |= f.made_by.iter().any(|(view, id)| !owes.iter().any(|o| o.id(view) == Some(id.as_str())));
        let writes: std::collections::HashSet<&str> = f.parts.iter().filter(|p| p.rows > 0).map(|p| p.table.as_str()).chain(filed).collect();
        for t in &writes {
            for o in &owes {
                stale |= o.owed(t).iter().any(|v| !derived.contains(v.as_str()));
            }
        }
        // A view's rows that read a table the flush doesn't carry (a GROUP BY view's joins, M18b2) read it as of `packed`:
        // written since, it goes back to be packed again. And a flush that writes one works the groups it touches out again
        // from the view's source as of `packed` (`views::rework`), or adds the view's partial rows of an append to it, read
        // with the source as of `packed`: written since too, it goes back as well. (Packed before this leader's first commit but one: not known.)
        let since = |t: &str| f.packed > 0 && (f.packed + 1 < written.since || touched.contains(t) || written.tables.get(t).is_some_and(|at| *at > f.packed));
        for p in f.parts.iter().filter(|p| p.src.is_none()) {
            for (source, joins) in owes.iter().filter_map(|o| o.joins(&p.table)) {
                let reworks = p.rows > 0 && joins.iter().any(|t| writes.contains(t.as_str()));
                stale |= joins.iter().any(|t| since(t)) || reworks && since(source);
            }
            stale |= p.rows > 0 && owes.iter().filter_map(|o| o.marked(&p.table)).any(|t| since(t));
        }
        if stale {
            replies.push((reply, Outcome::Retry(vec![])));
            continue;
        }
        // 1. Rows for a table whose entry is moving (a rename, a swap, a drop: `Sequencer::hold`)
        // go back to be sent again once it has moved, to whichever table has the name then.
        let carries = |p: &&Part| p.src.is_some() && p.rows > 0; // (a writer's own rows)
        let holds = |t: &str| was_held.contains_key(t) || held.lock().unwrap().contains_key(t);
        // (a held table's rows go back whether written or derived from another table's, as a plain view's rows derived from its
        // source's flush are: a materialized view's rename holds its tables, `ddl::rename_view`. The source's flush goes back whole,
        // and is packed again with the views as they are then; a row that met the old name would be lost to the renamed view)
        // (never a flush made under the lake's lock, as every hold is: the hold is its maker's own)
        if !f.checked && f.parts.iter().any(|p| p.rows > 0 && holds(&p.table)) {
            replies.push((reply, Outcome::Retry(vec![])));
            continue;
        }
        // 2. Rows go only into a table that is there (a node may not have seen it renamed or
        // dropped yet), and into one with a UNIQUE constraint only from the leader's check (a node
        // may not know of an ALTER TABLE … ADD CONSTRAINT a moment ago), and an INSERT without a column list's
        // only by the columns' order the table has (a node may not have seen a move: `Part::placed`). Rows that
        // a node checked against other rules than the table has now, one of them added, dropped or changed meanwhile, are
        // refused, as stale (`Part::outdated`): the node that wrote them checks them again. Rows a node
        // packed before views joined the table (it was not `looked_up` then) are stale too: sent again, they go through the
        // leader's lock (`routed`), where the views see their groups. So are rows a node packed before views kept from each
        // change followed a keyed table (`taken_back`): sent again, they go through the leader's lock, which hands the views
        // the rows they replace (`constraints::append`, `write::changes_in`). Rows made for one table (`Src::for_table`) go into no other that took its name since.
        let (mut acks, mut bad, mut mine) = (vec![Ack::default(); f.parts.len()], vec![], HashMap::new());
        let ordered: Vec<bool> = f.parts.iter().map(|p| landing.orders(p)).collect(); // (asked once: from here on their locks last)
        let mut metas = HashMap::new(); // (each written part's table, for its producer's mark: `mark_name`)
        // (a table this flush makes is its own entry, `defined`; one that a flush before it makes isn't in the catalog yet: `made`, `coming`)
        let entry = |t: &str| {
            let own = f.defined.iter().find(|(n, _)| n == t).map(|(_, m)| m).or_else(|| made.get(t));
            own.cloned().or_else(|| acked.lock().unwrap().coming.get(t).map(|(_, m)| m.clone()))
        };
        for (i, p) in f.parts.iter().enumerate().filter(|(_, p)| carries(p)) {
            let meta = match entry(&p.table) {
                Some(m) => Some(m),
                None => lake.cat.meta(&table_key(&p.table)).await?,
            };
            match meta {
                None => acks[i].gone = true,
                Some(m) if p.src.as_ref().is_some_and(|s| !s.takes(&m)) => acks[i].gone = true, // (made for another table that had the name: `Src::for_table`)
                Some(m) if m.kept_by().is_some() => {
                    // (I9d's safety net: a node refuses them first, `TableMeta::rules`; a pointer move's file commit carries no rows)
                    acks[i].refused = true;
                    acks[i].kept = true;
                }
                Some(m) if !f.checked && m.enforced() && !p.src.as_ref().is_some_and(|s| s.keeps_uniques(&m)) => acks[i].refused = true,
                Some(m) if !f.checked && (m.looked_up || m.taken_back) => acks[i].stale = true,
                Some(m) if !f.checked && p.outdated(&m) => acks[i].stale = true,
                Some(m) if p.placed.is_some_and(|placed| !m.places(placed)) => acks[i].moved = true,
                Some(m) => {
                    metas.insert(i, m);
                    continue;
                }
            }
            bad.push(i);
        }
        // 3. Skip retries of committed batches, and batches whose `prev` no longer holds.
        // (A part without a producer name is at-least-once: nothing to check.)
        let refused = bad.clone();
        // (a parent these rows looked their keys up in let one go since, or may have, before this leader's first commit: looked up again)
        let (first_since, gone_at) = (written.since, &written.let_go);
        let parents_lost = |parents: &BTreeMap<String, u64>| parents.iter().any(|(t, at)| at + 1 < first_since || let_go.contains(t) || gone_at.get(t).is_some_and(|n| n > at));
        // (only a flush with a keyed part looks at the rows the flush's earlier parts put in: the sets are built for it alone)
        let keyed = f.parts.iter().any(|p| p.src.as_ref().is_some_and(|s| s.keys.is_some()));
        // (rows no sender numbers aren't looked at below: they count from the start)
        let unnumbered = f.parts.iter().enumerate().filter(|(i, p)| keyed && p.rows > 0 && !refused.contains(i) && p.src.as_ref().is_none_or(|s| s.producer.is_empty()));
        let mut here: HashSet<&str> = unnumbered.map(|(_, p)| p.table.as_str()).collect();
        let mut here_wide = HashSet::<&str>::new();
        for (i, p) in f.parts.iter().enumerate().filter(|(i, _)| !refused.contains(i)) {
            let Some(src) = p.src.as_ref().filter(|s| !s.producer.is_empty()) else {
                if parents_lost(&p.parents) {
                    acks[i].stale = true;
                    bad.push(i);
                }
                continue;
            };
            let meta = match (src.door, metas.get(&i)) {
                (true, None) => match entry(&f.parts[i].table) {
                    Some(m) => Some(m),
                    None => lake.cat.meta(&table_key(&f.parts[i].table)).await?, // (a batch of no rows: its seq alone)
                },
                (_, m) => m.cloned(),
            };
            let name = meta.map_or(std::borrow::Cow::Borrowed(src.producer.as_str()), |m| mark_name(src, &m));
            match src.stands(producers.seq_of(lake, &name, &[&mine, &seqs]).await?) {
                Stands::In => acks[i].duplicate = true,
                Stands::Early => acks[i].conflict = true,
                Stands::Next(_) if parents_lost(&p.parents) => acks[i].stale = true, // (before its mark is taken, or the same rows sent again would be a duplicate; after `In`, or rows already in would be stale)
                // (its rows' locks ran out before it got here, or a leader before this one gave them: another may have changed those rows
                // since, and its own would go over that. Worked out again)
                Stands::Next(_) if p.rows > 0 && p.locked.is_some() && !ordered[i] => acks[i].met = true,
                Stands::Next(mark) => {
                    if src.keys.as_ref().is_some_and(|k| met(k, &f.parts[i].table, written, &touched, &wide, &here, &here_wide)) {
                        acks[i].met = true; // (not written, and its mark stays: sent again, it is looked up again)
                    } else {
                        mine.insert(name.into_owned(), mark);
                        if keyed && f.parts[i].rows > 0 {
                            here.insert(f.parts[i].table.as_str());
                            if src.keys.as_ref().is_some_and(|k| k.unlocked) {
                                here_wide.insert(f.parts[i].table.as_str());
                            }
                        }
                        continue;
                    }
                }
            }
            bad.push(i);
        }
        if !bad.is_empty() && (f.checked || !f.filed.is_empty() || !f.defined.is_empty() || !f.puts.is_empty() || !f.deletes.is_empty() || !f.swaps.is_empty()) {
            replies.push((reply, Outcome::Acks(acks))); // (a change; a file commit already in: its job's seq; new tables and their rows, or drops: neither)
            continue;
        }
        if !bad.is_empty() && f.parts.iter().any(|p| p.src.is_none()) {
            // Views derived rows from the skipped batches too: the node must redo the flush.
            replies.push((reply, Outcome::Retry(bad.iter().map(|&i| (i, acks[i])).collect())));
            continue;
        }
        // A change or a COMMIT that read a table which took a door's rows since goes back, to read it again: they may be of a row
        // it writes, which its own would go over as if never written (`Flush::read`). So does one that looked in a child for rows
        // that name a key it takes away, where a child took a row or a file since (`Flush::children`): a row it didn't see may name it.
        let moved = |t: &String, at: &u64| at + 1 < written.since || touched.contains(t) || written.tables.get(t).is_some_and(|n| n > at);
        if f.read.iter().any(|(t, at)| at + 1 < written.since || loaded.contains(t) || written.loaded.get(t).is_some_and(|n| n > at)) || f.children.iter().any(|(t, at)| moved(t, at)) {
            replies.push((reply, Outcome::Acks(vec![Ack { behind: true, ..Default::default() }])));
            continue;
        }
        seqs.extend(mine);
        // (a part that moves its producer's mark with no rows writes its table too: what was judged by that mark goes back, `Owes::marked`)
        let writes = |p: &Part| p.rows > 0 || p.src.as_ref().is_some_and(|s| s.prev.is_some());
        touched.extend(f.parts.iter().enumerate().filter(|(i, p)| writes(p) && !bad.contains(i)).map(|(_, p)| p.table.clone()));
        if !f.checked {
            loaded.extend(f.parts.iter().enumerate().filter(|(i, p)| carries(p) && !bad.contains(i) && !ordered[*i]).map(|(_, p)| p.table.clone()));
        }
        let_go.extend(std::mem::take(&mut f.lets_go)); // (after its own check: a flush doesn't send itself back)
        touched.extend(f.filed.iter().filter(|x| !x.added.is_empty() || !x.removed.is_empty() || !x.deleted.is_empty()).map(|x| x.table.clone()));
        if keyed {
            wide.extend(f.parts.iter().enumerate().filter(|(i, p)| p.rows > 0 && !bad.contains(i) && p.src.as_ref().and_then(|s| s.keys).is_some_and(|k| k.unlocked)).map(|(_, p)| p.table.clone()));
        }
        // (new tables' entries, in the commit that appends their first rows: `txn::write_changes`)
        for (table, meta) in std::mem::take(&mut f.defined) {
            puts.push((table_key(&table), json(&*meta)));
            made.insert(table, meta);
        }
        // (and its drops' records: `txn::write_changes`)
        puts.append(&mut f.puts);
        lost.append(&mut f.deletes);
        let mut swapped = vec![];
        for (a, b) in std::mem::take(&mut f.swaps) {
            takes = Some(false); // (what a read sees changed)
            swapped.push(sequences.swap(lake, &a, &b, *next).await?);
            *next += 1; // (a number of its own, as a sequence's op above)
        }
        // 4. An object flush becomes the next segment, and so does a file commit; inline flushes
        // all go into one (below). A segment's number says which row of a key is the newest, so the flushes of a table are
        // numbered in the order they came: the inline ones before this get theirs first where it writes a table of theirs.
        let filings = std::mem::take(&mut f.filed);
        let inlined = f.path.is_empty() && filings.is_empty();
        let theirs = |t: &String| inline.parts.contains_key(t);
        if !inlined && (f.parts.iter().any(|p| p.rows > 0 && theirs(&p.table)) || filings.iter().any(|x| theirs(&x.table))) {
            inline.seal(next, &mut puts, &mut replies);
        }
        let base = if inlined { inline.data.len() as u64 } else { 0 };
        let mut parts: BTreeMap<String, Vec<(u64, u64, u64)>> = BTreeMap::new();
        let mut own = Authors::default(); // (this flush's own segment's; an inlined flush's go into `inline.authors`)
        let into = if inlined { &mut inline.authors } else { &mut own };
        let before = |t: &str| if inlined { inline.parts.get(t).map_or(0, |v| v.iter().map(|p| p.2).sum()) } else { 0 };
        for (i, p) in f.parts.iter().enumerate().filter(|(i, p)| p.rows > 0 && !bad.contains(i)) {
            let rows = parts.entry(p.table.clone()).or_default();
            acks[i].row = before(&p.table) + rows.iter().map(|p| p.2).sum::<u64>();
            rows.push((base + p.off, p.len, p.rows));
            into.part(&p.table, p.src.as_ref().and_then(|s| s.by.as_ref()));
            lake.backlog.add(*next, p.rows);
        }
        let seg = match (parts.is_empty() && filings.is_empty(), inlined) {
            // (a mark alone, `Owes::marked`: its commit's last number, set below, so a read as of it has every row before it)
            (true, _) if f.parts.iter().enumerate().any(|(i, p)| writes(p) && !bad.contains(&i)) => u64::MAX,
            (true, _) => 0,
            (false, true) => {
                inline.data.extend_from_slice(&f.data);
                parts.into_iter().for_each(|(t, p)| inline.parts.entry(t).or_default().extend(p));
                u64::MAX // the inline segment's number, set as it gets one (`Inline::seal`)
            }
            (false, false) => {
                let (seg, ts) = (*next, now_ms());
                let mut files = BTreeMap::new();
                for Filing { table, mut meta, mut added, removed, deleted, also, gone, by } in filings {
                    added.iter_mut().for_each(|d| stamp_file(d, seg, ts));
                    meta.files.extend(added.iter().cloned());
                    meta.rows_at = seg;
                    puts.push((table_key(&table), json(&meta))); // (the leader's, under the lake's lock)
                    puts.extend(also); // (a COPY INTO file's record: in the commit that records its rows)
                    lost.extend(gone);
                    files.insert(table, Filed { added, removed, deleted, by: own.place(by.as_ref()) });
                }
                let (authors, by) = own.fields();
                *next += span(&parts, &files);
                if f.path.is_empty() && !f.data.is_empty() {
                    puts.push((data_key(seg), f.data.to_vec()));
                }
                puts.push((seg_key(seg), json(&Segment { path: f.path, parts, ts_ms: ts, files, authors, by })));
                seg
            }
        };
        acks.iter_mut().enumerate().filter(|(i, _)| !bad.contains(i)).for_each(|(_, a)| a.seg = seg);
        acks.append(&mut swapped);
        replies.push((reply, Outcome::Acks(acks)));
    }
    inline.seal(next, &mut puts, &mut replies);
    let last = *next - 1; // (this commit's)
    for (_, o) in replies.iter_mut() {
        if let Outcome::Acks(acks) = o {
            acks.iter_mut().filter(|a| a.seg == u64::MAX).for_each(|a| a.seg = last);
        }
    }
    written.tables.extend(touched.into_iter().map(|t| (t, last))); // (`since`)
    written.loaded.extend(loaded.into_iter().map(|t| (t, last)));
    written.let_go.extend(let_go.into_iter().map(|t| (t, last)));
    written.wide.extend(wide.into_iter().map(|t| (t, last)));
    // 5. One catalog write for everything; acks once it's committed (see `Lake::commits`).
    puts.extend(producers.keyed(&seqs)); // (the marks' expiries: those due go in an upkeep commit, `tend`)
    puts.extend(seqs.iter().map(|(p, s)| (producer_key(p), json(s))));
    puts.push(("n".into(), json(next)));
    if *block != blocks {
        puts.push(("b".into(), json(block)));
    }
    let (counters, mut dropped) = sequences.writes();
    dropped.extend(lost);
    puts.extend(counters);
    if takes == Some(true) {
        puts.push((crate::store::QUIET.into(), json(&true))); // (remembered answers stay, unless something else here is loud)
    }
    let t0 = lake.cat.stage("built", start);
    let durable = match lake.cat.write_with(puts, &dropped, changes).await? {
        Some(durable) => durable,
        None => lake.cat.left.answered(()), // (nothing to write: durable already)
    };
    acked.lock().unwrap().coming.extend(made.into_iter().map(|(t, m)| (t, (this, m))));
    // (the job marks this commit deleted: forgotten once the delete is written, so the cache holds
    // them until then; `copy::entries`)
    forget_producers(lake, dropped.iter().filter_map(|k| k.strip_prefix("p/job:").map(|j| format!("job:{j}"))));
    producers.remember(seqs);
    let (lake, ms) = (lake.clone(), ms.clone());
    let node = lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let done = durable.await.is_ok();
        drop(landing);
        acked.lock().unwrap().coming.retain(|_, (at, _)| *at != this);
        if done {
            let mut ms = ms.lock().unwrap();
            if ms.len() >= 10_000 {
                ms.drain(..5_000); // keep recent samples only
            }
            ms.push(t0.elapsed().as_secs_f64() * 1e3);
            drop(ms);
            lake.cat.stage("commit", t0); // (from `order` to here: the commit /stats times)
            maybe_crash("after_commit", &lake.node);
            for (reply, outcome) in replies {
                let _ = reply.send(outcome);
            }
            let mut acked = acked.lock().unwrap();
            acked.upto = acked.upto.max(this);
            let upto = acked.upto;
            let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut acked.barriers).into_iter().partition(|(at, _)| *at <= upto);
            acked.barriers = later;
            for (_, reply) in now {
                let _ = reply.send(Outcome::Acks(vec![]));
            }
        } else {
            // (not committed: the barriers waiting for it are dropped, an error to their holds, as its own flushes' replies are)
            acked.lock().unwrap().barriers.retain(|(at, _)| *at > this);
        }
        drop(slot);
    });
    Ok(())
}

/// The numbers a segment takes: one, and one more for each `1 << ORD_BITS` rows of a table in it,
/// its files' rows after its parts' (its rows' places, `ord`, run on into them).
pub fn span(parts: &BTreeMap<String, Vec<(u64, u64, u64)>>, files: &BTreeMap<String, Filed>) -> u64 {
    let rows = |t: &String| parts.get(t).map_or(0, |p| p.iter().map(|x| x.2).sum::<u64>()) + files.get(t).map_or(0, |f| f.added.iter().map(|d| d.rows).sum());
    1 + parts.keys().chain(files.keys()).map(|t| rows(t).saturating_sub(1) >> ORD_BITS).max().unwrap_or(0)
}

/// A file a commit takes in, as of that commit (`seg`, at `ms`): its place in the table's files,
/// and the lineage it was given without them completed (its rows' `_version` and times).
fn stamp_file(d: &mut DataFile, seg: u64, ms: u64) {
    d.ord = seg;
    if let Some(l) = d.lineage.as_mut().filter(|l| l.version == 0) {
        (l.version, l.ms) = (seg, ms);
        // (in the form the file keeps its other ranges: typed only where the lake already is, format 8)
        let (stats, bounds) = crate::bounds::kept(&crate::row_stamps::system_stats(l, d.rows), !d.bounds.is_empty());
        d.stats.extend(stats);
        d.bounds.extend(bounds);
    }
}

// ---------------------------------------------------------------- encoding

/// Batches as one Arrow IPC stream, ZSTD-compressed unless they hold under 1 KB of values (or a page writes them): a row or
/// two doesn't compress (Arrow then writes its buffers as they are anyway), and each stream makes a
/// ZSTD context of its own, which cost a one-row batch 28–45 µs against 3–5 µs written plain. A batch
/// is cut into a row slice per `SLICE` bytes of values, up to the node's partitions, and the slices are encoded
/// at once: ZSTD compresses on one core (an SF1 HTTP load of 1M-row appends took 10.1–10.6 s whole and
/// 7.8–9.0 s in slices, with the same log bytes). The slices' messages go in order, so the stream reads
/// as if the batch were written whole, in as many batches as slices: a reader takes them all (`constraints::decode`),
/// and a logged batch's row ids, one first id for the stream (`sys::compact`), run on across them (`decode_part`).
pub fn encode_ipc(batches: &[RecordBatch]) -> Result<Vec<u8>> { encode_sliced(batches, slices_of) }

/// ZSTD's level, a data file's too: TPC-H's rows are written a quarter faster than at Arrow's own, 3, in 1 to 4% more bytes, and
/// a logged batch lives until its rows are in files.
const LEVEL: i32 = 1;

/// The bytes of values per row slice of a batch: a batch takes one slice per this many, up to `slices_here`.
const SLICE: usize = 8 << 20;

/// The most row slices a batch takes on this machine: the process's core budget (`store::partitions_of`, which
/// `PONDRA_CORES` sets, capped by the process's memory for queries). One on one loop (a page's: `Machine::one_loop`), where a
/// thread spawn panics.
fn slices_here() -> usize {
    if crate::machine::process().one_loop() {
        return 1;
    }
    crate::store::partitions_of(crate::store::memory_limit())
}

/// How many slices a batch of this many bytes of values is cut into on this machine.
fn slices_of(values: usize) -> usize { (values / SLICE).clamp(1, slices_here()) }

/// Bytes in the pieces they were made in, in order: a big one is kept as it is and small ones are put together, so what is written
/// from them (a log object, `pack_as`) is never held a second time as one run of bytes (ADR-117).
#[derive(Default)]
struct Pieces {
    done: Vec<Bytes>,
    last: Vec<u8>, // (still added to: after `done`)
}

impl Pieces {
    /// The least a piece of its own holds.
    const OWN: usize = 1 << 20;

    fn len(&self) -> usize { self.done.iter().map(Bytes::len).sum::<usize>() + self.last.len() }

    fn push(&mut self, bytes: Bytes) {
        if bytes.len() < Self::OWN {
            return self.last.extend_from_slice(&bytes);
        }
        self.end_last();
        self.done.push(bytes);
    }

    fn append(&mut self, more: Pieces) { more.into_iter().for_each(|b| self.push(b)); }

    fn end_last(&mut self) {
        if !self.last.is_empty() {
            self.done.push(std::mem::take(&mut self.last).into());
        }
    }

    /// One run of bytes: copied only where there are several pieces, each let go as it is.
    fn whole(self) -> Vec<u8> {
        if self.done.is_empty() {
            return self.last;
        }
        let mut all = Vec::with_capacity(self.len());
        self.into_iter().for_each(|b| all.extend_from_slice(&b));
        all
    }
}

impl IntoIterator for Pieces {
    type Item = Bytes;
    type IntoIter = std::vec::IntoIter<Bytes>;
    fn into_iter(mut self) -> Self::IntoIter {
        self.end_last();
        self.done.into_iter()
    }
}

/// The batches as one Arrow IPC stream, each cut into `slices(values)` row slices, where `values` is the batch's bytes
/// of values. One path for every batch, as StreamWriter does inside (the schema message, then each batch's dictionary
/// messages and batch message, then the end-of-stream marker), so one slice writes StreamWriter's bytes. A batch's
/// slices are encoded on scoped threads, each with a dictionary tracker and a codec context of its own, and their
/// messages are appended in row order. A schema with a dictionary column is never cut: each slice would carry its own
/// dictionaries, which a reader takes as replacements of the first.
pub fn encode_sliced(batches: &[RecordBatch], slices: impl Fn(usize) -> usize) -> Result<Vec<u8>> {
    Ok(encode_pieces(batches, slices, CompressionType::ZSTD)?.whole())
}

/// `encode_ipc`, compressed by LZ4: what a shuffle's pieces are sent and kept as (`spill.rs`). They live for one query,
/// and LZ4 writes them about 2 times as fast as ZSTD and reads them 3 times as fast, at about 1.6 times the bytes
/// (TPC-DS web_sales' keys and sums, 12-06). On 3 nodes of 2 cores, TPC-DS SF10's shuffles went 5 to 27% faster.
pub fn encode_piece(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    Ok(encode_pieces(batches, slices_of, CompressionType::LZ4_FRAME)?.whole())
}

fn encode_pieces(batches: &[RecordBatch], slices: impl Fn(usize) -> usize, codec: CompressionType) -> Result<Pieces> {
    let values: usize = batches.iter().map(crate::answer::size).fold(0, usize::saturating_add);
    // (compressed only where a usize is 8 bytes: arrow-ipc 59 writes a compressed buffer's length as a `usize`, 4 bytes on a
    // page's wasm32, and reads it back as 8, so a page's log couldn't be read ("Invalid uncompressed length"); 60 fixes it,
    // as for a page's spill, `optimize.rs`)
    let codec = (values >= 1024 && usize::BITS == 64).then_some(codec);
    let opts = IpcWriteOptions::default().try_with_compression(codec)?.try_with_compression_level(codec.filter(|c| *c == CompressionType::ZSTD).map(|_| LEVEL))?;
    let own = if codec == Some(CompressionType::ZSTD) { values } else { 0 }; // (the log's: a shuffle's pieces are a query's work)
    let schema = batches[0].schema();
    let dictionaries = schema.fields().iter().any(|f| has_dictionary(f.data_type()));
    let generator = IpcDataGenerator {};
    let mut tracker = DictionaryTracker::new(false);
    let mut ctx = IpcWriteContext::default();
    let mut buf = Pieces::default();
    add_message(&mut buf, generator.schema_to_bytes_with_dictionary_tracker(&schema, &mut tracker, &opts), &opts)?;
    for b in batches {
        let b = crate::answer::compact(b.clone());
        let n = if dictionaries { 1 } else { slices(crate::answer::size(&b)).min(b.num_rows()) };
        if n <= 1 {
            let (dicts, batch) = generator.encode(&b, &mut tracker, &opts, &mut ctx)?;
            for m in dicts.into_iter().chain(std::iter::once(batch)) {
                add_message(&mut buf, m, &opts)?;
            }
            continue;
        }
        let rows = b.num_rows();
        // (the scoped threads block this task until they are done, as the encode on this thread did: nothing new
        // waits on the runtime)
        let parts = std::thread::scope(|s| {
            let jobs: Vec<_> = (0..n)
                .map(|i| {
                    let part = b.slice(i * rows / n, (i + 1) * rows / n - i * rows / n);
                    let opts = &opts;
                    s.spawn(move || crate::machine::own_work(own, || encode_slice(&part, opts)))
                })
                .collect();
            jobs.into_iter().map(|j| j.join().unwrap_or_else(|_| Err(anyhow!("a log slice's encoder panicked")))).collect::<Result<Vec<_>>>()
        })?;
        parts.into_iter().for_each(|p| buf.append(p));
    }
    // The end-of-stream marker: the continuation marker, then a zero length (metadata V5, as the writer writes it).
    buf.last.extend_from_slice(&[0xff; 4]);
    buf.last.extend_from_slice(&0u32.to_le_bytes());
    Ok(buf)
}

/// A message's header (which says its body's length), then its body, padded as the encoder left it: `write_message`'s bytes, the
/// body not copied where it is a piece of its own.
fn add_message(to: &mut Pieces, mut message: EncodedData, opts: &IpcWriteOptions) -> Result<()> {
    let body = std::mem::take(&mut message.arrow_data);
    write_message(&mut to.last, message, opts)?;
    to.push(body.into());
    Ok(())
}

/// One slice's messages: its dictionaries (none for a schema without them), then its batch, with a dictionary tracker
/// and a codec context of its own.
fn encode_slice(part: &RecordBatch, opts: &IpcWriteOptions) -> Result<Pieces> {
    let mut tracker = DictionaryTracker::new(false);
    let mut ctx = IpcWriteContext::default();
    let (dicts, batch) = IpcDataGenerator {}.encode(part, &mut tracker, opts, &mut ctx)?;
    let mut out = Pieces::default();
    for m in dicts.into_iter().chain(std::iter::once(batch)) {
        add_message(&mut out, m, opts)?;
    }
    Ok(out)
}

/// Whether a type holds a dictionary anywhere in it.
fn has_dictionary(dt: &DataType) -> bool {
    match dt {
        DataType::Dictionary(..) => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_dictionary(f.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| has_dictionary(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::ListView(f) | DataType::LargeListView(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => {
            has_dictionary(f.data_type())
        }
        DataType::RunEndEncoded(_, values) => has_dictionary(values.data_type()),
        _ => false,
    }
}

/// The batches of one Arrow IPC stream.
pub fn decode(ipc: &[u8]) -> Result<Vec<RecordBatch>> {
    Ok(StreamReader::try_new(ipc, None)?.collect::<Result<_, _>>()?)
}

/// The batches of one part of a segment (`pack_with`: one batch, `sys::compact`ed, maybe in row slices), as they were
/// appended: each batch's packed numbers made as they were (`packed_rows::unpack`), each slice's `_row_id`s run on from the
/// slices before it (`sys::expand`). With `only`, its columns alone: the others' bytes are passed over, not unpacked (one is
/// read where the part has none of them, for its rows' count).
///
/// Each batch is decoded as it is asked for: a fold takes a part a slice at a time (`query::tail_stream`).
pub fn part_slices(ipc: Bytes, only: Option<&Schema>) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + use<>> { Slice::whole(ipc).batches(only) }

/// A part of a segment, or one of its row slices (`cut`) with the schema's message before it: a stream either way.
pub struct Slice {
    schema: Bytes, // (none before a whole part, which begins with it)
    rows: Bytes,
    at: i64, // the part's rows before it
}

impl Slice {
    fn whole(part: Bytes) -> Slice { Slice { schema: Bytes::new(), rows: part, at: 0 } }

    /// Its bytes in the log.
    pub fn len(&self) -> usize { self.rows.len() }

    /// Its batches (`part_slices`).
    pub fn batches(self, only: Option<&Schema>) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + use<>> {
        use bytes::Buf;
        let read = |asked| StreamReader::try_new(self.schema.clone().chain(self.rows.clone()).reader(), asked);
        let mut stream = read(None)?;
        if let Some(only) = only {
            let held = stream.schema();
            let asked: Vec<usize> = (0..held.fields().len()).filter(|&i| only.index_of(held.field(i).name()).is_ok()).collect();
            stream = read(Some(if asked.is_empty() { (0..held.fields().len().min(1)).collect() } else { asked }))?;
        }
        let mut at = self.at;
        Ok(stream.map(move |b| as_appended(b?, &mut at)))
    }
}

/// A part's row slices (`encode_sliced`), each to be read by itself, on a core of its own: their batches in order are the
/// part's. The part whole where it holds dictionaries, which its later batches may read too.
pub fn cut(part: Bytes) -> Result<Vec<Slice>> {
    let word = |at: usize| part.get(at..at + 4).map_or(0, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]));
    let (mut out, mut schema, mut from, mut at) = (vec![], Bytes::new(), 0, 0);
    loop {
        let header = from + if word(from) == u32::MAX { 8 } else { 4 };
        let body = header + word(header - 4) as usize;
        if body == header {
            return Ok(out); // (the end's marker, or the end)
        }
        let short = || anyhow!("a part of the log is cut short");
        // (its error is no `Error` in a page's build)
        let message = root_as_message(part.get(header..body).ok_or_else(short)?).map_err(|e| anyhow!("a part of the log can't be read: {e}"))?;
        let end = body + usize::try_from(message.bodyLength())?;
        anyhow::ensure!(end <= part.len(), short());
        match (message.header_type(), message.header_as_record_batch()) {
            (MessageHeader::Schema, _) => schema = part.slice(from..end),
            (_, Some(batch)) => {
                out.push(Slice { schema: schema.clone(), rows: part.slice(from..end), at });
                at += batch.length();
            }
            _ => return Ok(vec![Slice::whole(part)]),
        }
        from = end;
    }
}

/// A slice of a part as it was appended, its rows from the part's `at`th on, which it moves past them.
fn as_appended(b: RecordBatch, at: &mut i64) -> Result<RecordBatch> {
    let b = crate::packed_rows::unpack(b)?;
    let from = *at;
    *at += b.num_rows() as i64;
    crate::row_stamps::expand(b, from)
}

/// `part_slices` of a part whose bytes come in pieces: `push` takes the next one once `next` gave every slice whose bytes are here.
#[derive(Default)]
pub struct PartReader {
    stream: StreamDecoder,
    piece: Buffer,
    at: i64,
}

impl PartReader {
    /// The next piece of the part it reads, or the first of another (`first`), which that one must have come to its end for.
    pub fn push(&mut self, piece: Bytes, first: bool) -> Result<()> {
        if first {
            self.end()?;
            *self = Self::default();
        }
        self.piece = piece.into();
        Ok(())
    }

    pub fn next(&mut self) -> Result<Option<RecordBatch>> { self.stream.decode(&mut self.piece)?.map(|b| as_appended(b, &mut self.at)).transpose() }

    /// Refuses a part cut short.
    pub fn end(&mut self) -> Result<()> { Ok(self.stream.finish()?) }
}

/// Milliseconds since the Unix epoch: the machine's clock on a node, the browser's on a page (`clock::wall_ms`).
pub fn now_ms() -> u64 { crate::clock::wall_ms() }

/// Microseconds since the Unix epoch (`clock::wall_us`).
pub fn now_us() -> u64 { crate::clock::wall_us() }

/// Rows per table in log segments (after, upto] (`None`: to the end), from segment metadata only.
pub async fn backlog(lake: &Lake, after: u64, upto: Option<u64>) -> Result<BTreeMap<String, u64>> {
    waiting(lake, after, upto, |_| None).await
}

/// Does segment `n` hold rows that a table hasn't tiered past (`mark`: a table's; None: there is no such table)? The log
/// keeps every such segment (`tier::expire`); any other may go at any moment, though an idle table's old mark is before it.
pub fn holds_rows(seg: &Segment, n: u64, mark: impl Fn(&str) -> Option<u64>) -> bool { seg.parts.keys().any(|t| mark(t).is_some_and(|m| n > m)) }

/// `backlog`, each table's from its own mark (`mark`: its `tiered`, the segment its files hold the log to): the rows
/// still to tier. A table's rows at or below its mark are in its files already, so a table whose mark is above `after`
/// isn't counted for them; one with no mark counts from `after`.
pub async fn waiting(lake: &Lake, after: u64, upto: Option<u64>, mark: impl Fn(&str) -> Option<u64>) -> Result<BTreeMap<String, u64>> {
    let mut rows = BTreeMap::new();
    let end = upto.map_or("s0".to_string(), |u| seg_key(u + 1));
    for (key, seg) in lake.cat.segments(&seg_key(after + 1), &end).await? {
        let n = key[2..].parse::<u64>()?;
        for (table, parts) in seg.parts.iter().filter(|(t, _)| mark(t).is_none_or(|m| n > m)) {
            *rows.entry(table.clone()).or_default() += parts.iter().map(|p| p.2).sum::<u64>();
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A part's batches, all at once.
    fn decode_part(ipc: &[u8], only: Option<&Schema>) -> Result<Vec<RecordBatch>> { part_slices(Bytes::copy_from_slice(ipc), only)?.collect() }
    use crate::kv;
    use datafusion::arrow::array::{ArrayRef, DictionaryArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::ipc::writer::StreamWriter;

    /// A process's own block of row ids costs no commit: the counter goes in with the catalog's next write, whoever's, so with or
    /// before every row that has one of its ids, and a write that fails leaves it to the next. A block another node asks for is in
    /// before it is answered. A block that no write followed is the next leader's to give, and never the same process's twice.
    #[tokio::test]
    async fn a_leaders_own_block_of_row_ids_goes_in_with_the_next_write() -> Result<()> {
        let url = format!("memory://ids-{}", uuid::Uuid::new_v4().simple());
        let open = |view| Lake::open_as(&url, view, crate::node_state::NodeState::unhosted());
        let fails = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let lake = open(Some(Box::new(Flaky(fails.clone())) as kv::View)).await?;
        let seq = Sequencer::start(lake.clone(), None).await?;
        let (before, put) = (lake.cat.committed(), || vec![("x/any".to_string(), b"1".to_vec())]);
        let first = seq.block().await?;
        assert_eq!((seq.block().await?, lake.cat.committed(), lake.cat.get::<u64>("b").await?), (first + 1, before, None), "two blocks, no commit");
        fails.store(true, Ordering::Relaxed);
        assert!(lake.cat.commit(put(), &[]).await.is_err(), "a write that fails");
        lake.cat.commit(put(), &[]).await?;
        assert_eq!((lake.cat.committed(), lake.cat.get::<u64>("b").await?), (before + 1, Some(first + 2)), "in with the next, which isn't the log's");
        let own = seq.block().await?;
        assert_eq!((To::Local(seq.clone()).block().await?, lake.cat.get::<u64>("b").await?), (own + 1, Some(own + 2)), "one asked for by another node is in");
        assert_eq!(seq.block().await?, own + 2);
        assert_eq!(Sequencer::start(lake.clone(), None).await?.block().await?, own + 3, "a sequencer after it, over the same lake");
        // (what led never follows: its ids go to no other leader)
        assert!(lake.to.set(To::leader(&lake, "10.0.0.2:8080".into())).is_err());
        lake.cat.close().await?;
        let next = open(None).await?;
        assert_eq!(Sequencer::start(next.clone(), None).await?.block().await?, own + 2, "no write followed them, so no row has an id of theirs");
        next.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// Rows that come while a block of row ids is asked for take theirs from that block, not from one of their own each. Where no
    /// block comes, each asks for itself and says why.
    #[tokio::test]
    async fn rows_wait_for_the_block_of_ids_already_asked_for() -> Result<()> {
        let url = format!("memory://ids-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        let gone = To::leader(&lake, "127.0.0.1:1".into());
        let (a, b) = tokio::join!(ids(&lake, &gone, 1), ids(&lake, &gone, 1));
        assert!(a.is_err() && b.is_err(), "no leader, no block");
        let to = To::Local(Sequencer::start(lake.clone(), None).await?);
        let (none, three, two) = tokio::join!(ids(&lake, &to, 0), ids(&lake, &to, 3), ids(&lake, &to, 2));
        let (none, three, two) = (none?, three?, two?);
        assert!(none >> 32 == three >> 32 && three >> 32 == two >> 32 && three != two, "one block for all: {none} {three} {two}");
        lake.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// Past the log's line a big write waits for tiering, in the sequencer and before it takes the lake's lock, and a small one goes
    /// on a quarter further. Tiering takes the lock for its folds only once the small ones wait too.
    #[tokio::test]
    async fn a_small_write_goes_past_the_line_a_big_one_waits_at() -> Result<()> {
        let url = format!("memory://line-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        let seq = Sequencer::start(lake.clone(), Some(Pace { rows: 1000, lock: Arc::new(crate::lake_lock::LakeLock::of(&lake)) })).await?;
        let table = Arc::new(TableMeta::with_columns(vec![("k".into(), "BIGINT".into())]));
        seq.submit(Flush { defined: vec![("t".into(), table)], ..Default::default() }).await?;
        let flush = async |n: u64, rows: i64| {
            let batch = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef)]).unwrap();
            let src = Src { producer: format!("w{n}"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None };
            pack(&lake, &[Append { table: "t".into(), src, batch, ack: oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None }]).await
        };
        let holds = |rows: u64| lake.backlog.passed(u64::MAX, rows);
        let (at_once, goes) = (Duration::from_millis(300), Duration::from_secs(20));
        holds(1000);
        tokio::time::timeout(goes, seq.submit(flush(1, 11).await?)).await.expect("up to the line any write goes in")?;
        holds(1200);
        tokio::time::timeout(goes, seq.submit(flush(2, 10).await?)).await.expect("past it a small one still does")?;
        assert!(!seq.behind(&lake, 0), "and tiering leaves the lock to the writers");
        let (mut big, mut before_the_lock) = (Box::pin(seq.submit(flush(3, 11).await?)), Box::pin(seq.paced(&lake, 11)));
        assert!(tokio::time::timeout(at_once, &mut big).await.is_err(), "a big one waits");
        assert!(tokio::time::timeout(at_once, &mut before_the_lock).await.is_err(), "and one that is to take the lock, before it does");
        holds(1251);
        assert!(seq.behind(&lake, 0));
        assert!(tokio::time::timeout(at_once, seq.paced(&lake, 1)).await.is_err(), "a quarter past it a small one waits too");
        holds(0);
        big.await?; // (tiered: they go on)
        before_the_lock.await;
        assert_eq!(lake.backlog.rows(), 11, "the big one is in");
        lake.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// A round's look at the log sets the count right through its commit, and leaves what came after it. With no look for long the
    /// count holds, and what it keeps of the commits stays small.
    #[test]
    fn a_look_at_the_log_sets_the_count_of_its_waiting_rows_right() {
        let count = Backlog::default();
        for (n, rows) in [(5, 10), (5, 1), (6, 3), (7, 20)] {
            count.add(n, rows);
        }
        count.passed(6, 4); // (ten of them were of a table that went)
        assert_eq!(count.rows(), 24);
        count.folded(4);
        count.passed(7, 20);
        assert_eq!(count.rows(), 20);
        count.folded(30);
        assert_eq!(count.rows(), 0, "never below none");
        (8..20_008).for_each(|n| count.add(n, 1));
        assert!(count.rows() == 20_000 && count.since.lock().unwrap().len() <= 4096);
        count.passed(20_006, 0);
        assert_eq!(count.rows(), 1);
    }

    /// A node that is leaving sends its own lines to its leader as `later`: nobody waits for them, so the leader answers once they are
    /// queued. A user's rows it sends are still answered once committed, and a flush sent twice lands once. Nothing is left unseen.
    #[tokio::test]
    async fn a_leaving_nodes_own_lines_are_let_go_once_queued_and_a_users_rows_wait_for_their_commit() -> Result<()> {
        let url = format!("memory://later-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        let seq = Sequencer::start(lake.clone(), None).await?;
        let made = |name: &str| (name.to_string(), Arc::new(TableMeta::with_columns(vec![("k".into(), "BIGINT".into())])));
        seq.submit(Flush { defined: vec![made("t"), made("pondra$history")], ..Default::default() }).await?;
        let line = |table: &str, n: u64| {
            let batch = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(1..=2)) as ArrayRef)]).unwrap();
            let src = Src { producer: "guest".into(), seq: n, prev: None, door: false, for_table: None, by: None, keys: None };
            Append { table: table.into(), src, batch, ack: oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None }
        };
        let outcome = |o: Outcome| match o {
            Outcome::Acks(acks) => acks,
            _ => panic!("acks expected"),
        };
        lake.log.leaving.store(true, Ordering::Relaxed);
        // (a user's rows: not let go, though the node is leaving, so the leader answers once they are committed)
        let rows = pack(&lake, &[line("t", 1)]).await?;
        assert!(!later_ok(&lake, &rows), "a user's rows are never let go");
        let acks = outcome(answer_flush(&seq, rows).await?);
        assert!(acks[0].seg > 0 && !acks[0].duplicate, "answered by its commit");
        let again = outcome(answer_flush(&seq, pack(&lake, &[line("t", 1)]).await?).await?);
        assert!(again[0].duplicate, "the same producer and seq again: a duplicate, so it lands once");
        // (a line of the node's own: let go once queued, and the same line sent again lands once more)
        let committed = lake.cat.committed();
        let mut mine = pack(&lake, &[line("pondra$history", 1)]).await?;
        mine.later = later_ok(&lake, &mine);
        assert!(mine.later, "a leaving node's own line is let go");
        let quick = outcome(answer_flush(&seq, mine).await?);
        assert!(quick.iter().all(|a| a.seg == 0 && !a.duplicate), "answered with no commit of its own");
        let mut sent_again = pack(&lake, &[line("pondra$history", 1)]).await?;
        sent_again.later = true;
        answer_flush(&seq, sent_again).await?;
        seq.submit(Flush::default()).await?; // (a barrier: every flush sent before it is committed)
        assert_eq!(lake.cat.committed(), committed + 1, "the line lands once");
        assert_eq!(seq.left_unseen() + lake.cat.left.unseen(), 0, "nobody is left waiting for a write");
        lake.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// A program folds its lake's log into the store as it stops, once the log is long (`Catalog::checkpoint_last`): a lake that
    /// only short programs use has no node to do it. A short log stays as it is.
    #[tokio::test]
    async fn a_short_program_folds_a_long_log_as_it_stops() -> Result<()> {
        use futures::StreamExt;
        let url = format!("memory://folds-{}", uuid::Uuid::new_v4().simple());
        let open = |view| Lake::open_as(&url, view, crate::node_state::NodeState::unhosted());
        let write = |lake: Arc<Lake>, n: u64| async move {
            lake.cat.commit(vec![(format!("x/{n:02}"), b"1".to_vec())], &[]).await?;
            lake.cat.wait_durable(lake.cat.committed()).await; // (so each is a file of the log)
            anyhow::Ok(())
        };
        let manifests = |lake: Arc<Lake>| async move { lake.store.list(Some(&"catalog/manifest".into())).count().await };
        let first = open(None).await?;
        write(first.clone(), 0).await?;
        assert!(first.cat.snapshot(1).await?, "a snapshot, which a view needs");
        first.cat.close().await?;
        let view = kv::view(&first.store).await;
        assert!(view.is_some(), "the lake's view");
        let (lake, before) = (open(view).await?, manifests(first).await);
        write(lake.clone(), 1).await?;
        lake.cat.checkpoint_last().await?;
        assert_eq!(manifests(lake.clone()).await, before, "a short log stays");
        for n in 2..kv::slate::FOLD + 2 {
            write(lake.clone(), n).await?;
        }
        lake.cat.checkpoint_last().await?;
        assert!(manifests(lake.clone()).await > before, "a long one is folded");
        lake.cat.close().await?;
        let next = open(None).await?;
        assert_eq!(next.cat.scan_raw("x/", "x0").await?.len(), kv::slate::FOLD as usize + 2, "every write is there");
        next.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// A program of one statement (`answer_staged`) over a view: two commits are both answered before any of them is in the
    /// bucket, and once a wait asks, all they wrote is one file of the log. Closed and opened again, both are there.
    #[tokio::test]
    async fn a_program_of_one_statement_puts_all_it_wrote_in_one_file_of_the_log() -> Result<()> {
        use futures::StreamExt;
        let url = format!("memory://one-{}", uuid::Uuid::new_v4().simple());
        let open = |view| Lake::open_as(&url, view, crate::node_state::NodeState::unhosted());
        let files = |lake: Arc<Lake>| async move { lake.store.list(Some(&"catalog/wal".into())).count().await };
        let first = open(None).await?;
        first.cat.commit(vec![("x/0".to_string(), b"1".to_vec())], &[]).await?;
        first.cat.wait_durable(first.cat.committed()).await; // (so it is a file of the log)
        assert!(first.cat.snapshot(1).await?, "a snapshot, which a view needs");
        first.cat.close().await?;
        let view = kv::view(&first.store).await;
        assert!(view.is_some(), "the lake's view");
        let lake = open(view).await?;
        lake.cat.answer_staged(true);
        let (before, committed) = (files(lake.clone()).await, lake.cat.committed());
        lake.cat.commit(vec![("x/1".to_string(), b"1".to_vec())], &[]).await?;
        lake.cat.commit(vec![("x/2".to_string(), b"1".to_vec())], &[]).await?;
        assert_eq!(lake.cat.committed(), committed + 2, "both are answered");
        assert_eq!(files(lake.clone()).await, before, "neither is in the bucket yet");
        lake.cat.wait_durable(lake.cat.committed()).await;
        assert_eq!(files(lake.clone()).await, before + 1, "all they wrote is one file of the log");
        lake.cat.close().await?;
        let next = open(None).await?;
        assert_eq!(next.cat.scan_raw("x/", "x0").await?.len(), 3, "both are there");
        next.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// The store as a leader opens it, whose next write fails once this says so: a leader goes on from an error that isn't its end.
    struct Flaky(Arc<std::sync::atomic::AtomicBool>);

    impl kv::Viewed for Flaky {
        fn last(&self) -> u64 { 0 }

        fn behind(&self) -> u64 { 0 }

        fn due(&self) -> bool { false }

        fn led(&mut self, _: u64) {}

        fn unled(&mut self, _: Arc<crate::unled::Unled>) {}

        fn alone(&self) -> bool { true }

        fn open(self: Box<Self>, store: crate::store::Store, lake: String, cache_dir: Option<std::path::PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>) -> futures::future::BoxFuture<'static, Result<Arc<dyn kv::Kv>, kv::Error>> {
            Box::pin(async move { Ok(Arc::new(Once(kv::writer(store, &lake, cache_dir, local, node).await?, self.0)) as Arc<dyn kv::Kv>) })
        }
    }

    struct Once(Arc<dyn kv::Kv>, Arc<std::sync::atomic::AtomicBool>);

    impl crate::ledger::Charged for Once {
        fn held(&self) -> usize { self.0.held() }
    }

    #[async_trait::async_trait]
    impl kv::Kv for Once {
        async fn get(&self, key: &str, remote: bool) -> Result<Option<Bytes>, kv::Error> { self.0.get(key, remote).await }
        async fn scan(&self, range: std::ops::Range<Vec<u8>>, remote: bool) -> Result<BTreeMap<String, Bytes>, kv::Error> { self.0.scan(range, remote).await }
        fn is_writer(&self) -> bool { true }
        async fn write(&self, puts: &[(String, Bytes)], deletes: &[String]) -> Result<Arc<dyn kv::Written>, kv::Error> {
            match self.1.swap(false, Ordering::Relaxed) {
                true => Err(kv::Error::new(false, "this write fails")),
                false => self.0.write(puts, deletes).await,
            }
        }
        async fn checkpoint(&self) -> Result<(), kv::Error> { self.0.checkpoint().await }
        fn hurry(&self) { self.0.hurry() }
        async fn close(&self) -> Result<(), kv::Error> { self.0.close().await }
    }

    /// The log calls its commit hooks and names none (step 5 piece 6): this build's views are one, and two of one name
    /// stop the registry's build.
    /// A shuffle's piece is LZ4 (`encode_piece`): its buffers are LZ4 frames, none ZSTD's, and it reads back as written.
    #[test]
    fn a_shuffles_piece_is_lz4_and_reads_back() {
        let batch = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(0..10_000)) as ArrayRef)]).unwrap();
        let piece = encode_piece(std::slice::from_ref(&batch)).unwrap();
        let has = |magic: &[u8]| piece.windows(4).any(|w| w == magic);
        assert!(has(&[0x04, 0x22, 0x4D, 0x18]), "an LZ4 frame");
        assert!(!has(&[0x28, 0xB5, 0x2F, 0xFD]), "no ZSTD frame");
        assert_eq!(decode(&piece).unwrap(), vec![batch]);
    }

    /// Parts are encoded in their order, each with its own rows' count and bytes, on a thread that may block (more than a slice
    /// of values: the first round) as in place: `send` takes a retried append out by its part's index.
    #[tokio::test]
    async fn parts_are_encoded_in_their_order_wherever_that_is() {
        let of = |n: i64| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)]).unwrap();
        for big in [SLICE as i64 / 8 + 1, 10] {
            let part = |t: &str| Part { table: t.into(), off: 0, len: 0, rows: 0, src: None, placed: None, rules: None, held: None, parents: Default::default(), locked: None };
            let given = [("a", of(big)), ("b", of(0)), ("a", of(1))];
            let made: Vec<(Part, Vec<u8>)> = encoded(given.iter().map(|(t, b)| (part(t), b.clone())).collect(), false).await.unwrap().into_iter().map(|(p, b)| (p, b.whole())).collect();
            assert_eq!(made.len(), given.len());
            for ((part, bytes), (table, rows)) in made.iter().zip(&given) {
                assert_eq!((part.table.as_str(), part.rows as usize, bytes.is_empty()), (*table, rows.num_rows(), rows.num_rows() == 0));
                let read: usize = if bytes.is_empty() { 0 } else { decode(bytes).unwrap().iter().map(|b| b.num_rows()).sum() };
                assert_eq!(read, rows.num_rows());
            }
        }
    }

    /// A logged batch's numbers are packed once the lake is at `format::PACKED` (`logged`): a part's bytes hold the marks only
    /// then, and read back the same rows, whole, in some of their columns, and cut in slices with their row ids running on.
    #[tokio::test]
    async fn packed_rows_come_back_from_the_log() -> Result<()> {
        use datafusion::arrow::datatypes::Field;
        let url = format!("memory://packed-{}", uuid::Uuid::new_v4().simple());
        let lake = Lake::open_as(&url, None, crate::node_state::NodeState::unhosted()).await?;
        let rows = loaded(2_000);
        let part = || Part { table: "t".into(), off: 0, len: 0, rows: 0, src: None, placed: None, rules: None, held: None, parents: Default::default(), locked: None };
        let has = |bytes: &[u8]| bytes.windows(b"pondra.held".len()).any(|w| w == b"pondra.held");
        let read = |bytes: &[u8], only: Option<&Schema>| -> Result<RecordBatch> {
            let batches = decode_part(bytes, only)?;
            Ok(datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)?)
        };
        assert!(!crate::format::at_packed(&lake.cat).await, "a lake nobody stamped isn't at PACKED");
        let plain = encoded(vec![(part(), rows.clone())], crate::format::at_packed(&lake.cat).await).await?.remove(0).1.whole();
        assert!(!has(&plain), "as they were, before the format moves");
        crate::format::set(&lake, crate::format::PACKED).await?;
        let packed = encoded(vec![(part(), rows.clone())], crate::format::at_packed(&lake.cat).await).await?.remove(0).1.whole();
        assert!(has(&packed), "the marks, once the lake is at PACKED");
        let only = Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("price", DataType::Decimal128(15, 2), true)]);
        for bytes in [&plain, &packed] {
            assert_eq!(read(bytes, None)?, rows, "whole");
            let some = read(bytes, Some(&only))?;
            assert_eq!((some.num_columns(), some.column_by_name("k"), some.column_by_name("price")), (2, rows.column_by_name("k"), rows.column_by_name("price")), "two columns");
        }
        // (a stamped batch, packed, cut in four: each slice's row ids run on from the slices before)
        let stamped = crate::row_stamps::stamp(&rows, 7 << 32)?;
        let cut = encode_sliced(std::slice::from_ref(&logged(&stamped, true)?), |_| 4)?;
        assert!(has(cut.as_slice()), "a packed batch cut in slices");
        let back = decode_part(&cut, None)?;
        assert_eq!(back.len(), 4, "four slices");
        let ids: Vec<i64> = back.iter().flat_map(|b| b.column_by_name(crate::text::ROW_ID).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
        let first = 7i64 << 32;
        assert_eq!(ids, (first..first + 2_000).collect::<Vec<_>>(), "each row its own id, in order");
        lake.cat.close().await?;
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// A leader knows what came since its first commit alone (`Written::since`): keys looked up before that meet it, under a
    /// lock or not (invariant 561). From then on a look under a lock is met by the rows no lock held, and one without by any.
    #[test]
    fn keys_looked_up_before_a_new_leader_are_looked_up_again() {
        let of = |n: u64| HashMap::from([("t".to_string(), n)]);
        let none = HashSet::new();
        let at = |at, unlocked, w: &Written| met(&Looked { at, unlocked, alone: false, uniques: 0 }, "t", w, &none, &none, &HashSet::new(), &HashSet::new());
        let new = Written { since: 8, ..Default::default() };
        assert_eq!([at(6, false, &new), at(6, true, &new), at(7, false, &new), at(7, true, &new)], [true, true, false, false]);
        let rows = Written { since: 8, tables: of(9), ..Default::default() };
        assert_eq!([at(8, false, &rows), at(8, true, &rows), at(9, true, &rows)], [false, true, false]);
        let wide = Written { since: 8, tables: of(9), wide: of(9), ..Default::default() };
        assert_eq!([at(8, false, &wide), at(9, false, &wide)], [true, false]);
    }

    /// A flush a node that doesn't lead refused (421: a leader killed and started again, back as a follower of the term
    /// another took) is refused to its writers as never run, which a client sends again (57P03), not as an answer lost.
    #[test]
    fn a_flush_refused_by_a_node_that_doesnt_lead_is_asked_again() {
        use futures::StreamExt;
        let reply = |status| calls::Reply::new(status, None, None, futures::stream::empty().boxed());
        let e = led("127.0.0.1:8712", reply(421)).err().expect("refused");
        let refused = anyhow::Error::new(Refusal { why: format!("{e:#}"), lost: false }); // (as `send` gives it to each writer)
        assert_eq!((crate::codes::of(&e), crate::codes::of(&refused), unanswered(&refused)), ("57P03", "57P03", false), "{e:#}");
        assert!(led("127.0.0.1:8712", reply(200)).is_ok());
    }

    /// An answer lost on the way (the flush went, nothing came back) is 08006, which the clients send again, as when the node
    /// went mid-request, where the resend lands once: a job its client named, a door's or Kafka's producer and sequence. Where
    /// the resend would be another write (a statement's job made here, a transaction's own id, a COPY's) it is 40003, which our
    /// clients don't send again, with no promise (audit 12-21 H1); a producer with no name asked for at least once, and is told so.
    /// Still `unanswered` either way, so its locks wait for their lease. A refusal keeps its own.
    #[test]
    fn a_lost_answer_is_sent_again_only_where_it_lands_once() {
        let lost = |producer: &str| Refusal { why: "the answer to the append was lost".into(), lost: true }.told(producer);
        let (once, twice, unknown) = ("sent again, it lands once", "it may land twice", "look before sending it again");
        for (producer, code, says) in [
            ("sql:nightly-load", "08006", once),
            (&*format!("sql:auto-until{}-py-7", 1_766_300_000), "08006", once), // (the clients' own ids: the same on a resend)
            ("sql:auto-orders-3", "08006", once),
            ("txn:job-nightly:t", "08006", once),
            ("kafka:7:t", "08006", once),
            ("orders-feed", "08006", once), // (`/append`'s and Flight's DoPut producers, named by their clients)
            ("", "08006", twice),
            (&*format!("sql:{}", auto_job()), "40003", unknown),
            (&*format!("sql:{}#ddl0", auto_job()), "40003", unknown), // (a statement's DDL)
            (&*format!("job:{}", auto_job()), "40003", unknown), // (an INSERT's files)
            ("job:nightly-load", "08006", once),
            (&*format!("sql:auto-{}\u{e9}", "a".repeat(31)), "08006", once), // (a letter across the 32nd byte: audit 12-22 L4)
            ("txn:fl-0a1b2c:t", "40003", unknown),
            (&*format!("txn:job-{}:t", auto_job()), "40003", unknown), // (a transaction whose job was made here)
            ("copy:0f6c4c1e-2f5d-4b0a-9c55-0d3c2e8b1a77", "40003", unknown),
        ] {
            let e = lost(producer);
            assert_eq!((crate::codes::of(&e), unanswered(&e)), (code, true), "{producer}: {e:#}");
            assert_eq!(format!("{e}"), "the answer to the append was lost");
            assert!(format!("{e:#}").contains(says), "{producer}: {e:#}");
        }
        // (nor does the catalog's own answer, whose writer ended first, say that nothing landed: `lake_lock::Answer`)
        let (_, never) = oneshot::channel::<()>();
        let unheard = futures::executor::block_on(Arc::new(crate::lake_lock::Left::default()).answer(never)).unwrap_err();
        assert_eq!((crate::codes::of(&unheard), unanswered(&unheard)), ("40003", true), "{unheard:#}");
        assert!(format!("{unheard:#}").contains(unknown), "{unheard:#}");
        let refused = Refusal::from("no table t".to_string()).told("sql:nightly-load");
        assert_eq!((crate::codes::of(&refused).starts_with("08"), unanswered(&refused), format!("{refused}")), (false, false, "no table t".into()));
    }

    #[test]
    fn a_row_or_two_is_written_plain_and_more_compressed() {
        let rows = |n: i64| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef), ("s", Arc::new(StringArray::from_iter_values((0..n).map(|_| "x".repeat(22)))) as ArrayRef)]).unwrap();
        for (n, plain) in [(1, true), (1000, false)] {
            let b = rows(n);
            let ipc = encode_ipc(std::slice::from_ref(&b)).unwrap();
            assert_eq!(decode(&ipc).unwrap(), vec![b.clone()]);
            assert_eq!(ipc.len() == crate::answer::ipc(std::slice::from_ref(&b)).unwrap().len(), plain, "{n} rows");
        }
        let one = rows(1);
        let zstd = || {
            let mut w = StreamWriter::try_new_with_options(vec![], &one.schema(), IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD)).unwrap()).unwrap();
            w.write(&one).unwrap();
            w.finish().unwrap();
            w.into_inner().unwrap()
        };
        let t0 = datafusion::common::instant::Instant::now();
        (0..1000).for_each(|_| drop(zstd()));
        let t1 = datafusion::common::instant::Instant::now();
        (0..1000).for_each(|_| drop(encode_ipc(std::slice::from_ref(&one))));
        eprintln!("a one-row batch: {:.1} µs with ZSTD ({} bytes), {:.1} µs as written ({} bytes)", (t1 - t0).as_secs_f64() * 1e3, zstd().len(), t1.elapsed().as_secs_f64() * 1e3, encode_ipc(std::slice::from_ref(&one)).unwrap().len());
    }

    /// The encoder as it was before `encode_sliced`: one StreamWriter, every batch written whole.
    fn stream_writer_ipc(batches: &[RecordBatch]) -> Vec<u8> {
        let values: usize = batches.iter().flat_map(|b| b.columns()).map(|c| c.to_data().get_slice_memory_size().unwrap_or(usize::MAX)).fold(0, usize::saturating_add);
        let zstd = values >= 1024;
        let opts = IpcWriteOptions::default().try_with_compression(zstd.then_some(CompressionType::ZSTD)).unwrap().try_with_compression_level(zstd.then_some(LEVEL)).unwrap();
        let mut buf = vec![];
        let mut w = StreamWriter::try_new_with_options(&mut buf, &batches[0].schema(), opts).unwrap();
        for b in batches {
            w.write(&crate::answer::compact(b.clone())).unwrap();
        }
        w.finish().unwrap();
        drop(w);
        buf
    }

    /// `n` rows of an Int64, a nullable Int64 and a nullable Utf8.
    fn mixed(n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef),
            ("v", Arc::new(Int64Array::from_iter((0..n).map(|i| (i % 5 != 0).then_some(i)))) as ArrayRef),
            ("s", Arc::new(StringArray::from_iter((0..n).map(|i| (i % 7 != 0).then(|| format!("row {i}"))))) as ArrayRef),
        ])
        .unwrap()
    }

    /// Rows as a bulk load writes them: a BIGINT key, a DECIMAL(15,2), a DATE and a text, with NULLs.
    fn loaded(n: i64) -> RecordBatch {
        use datafusion::arrow::array::{Date32Array, Decimal128Array};
        RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from_iter_values(1..=n)) as ArrayRef),
            ("price", Arc::new(Decimal128Array::from_iter((0..n).map(|i| (i % 9 != 4).then_some(90_000 + i as i128 * 37))).with_precision_and_scale(15, 2).unwrap()) as ArrayRef),
            ("day", Arc::new(Date32Array::from_iter((0..n).map(|i| (i % 11 != 0).then_some(8_000 + i as i32 % 3_000)))) as ArrayRef),
            ("s", Arc::new(StringArray::from_iter((0..n).map(|i| (i % 7 != 0).then(|| format!("row {i}"))))) as ArrayRef),
        ])
        .unwrap()
    }

    #[test]
    fn one_slice_is_the_stream_writers_bytes() {
        let b = mixed(1003);
        let whole = vec![b.clone(), b.slice(0, 1), b.slice(500, 3)];
        assert_eq!(encode_sliced(&whole, |_| 1).unwrap(), stream_writer_ipc(&whole));
        let plain = vec![mixed(3)]; // under 1 KB of values: written plain
        assert_eq!(encode_sliced(&plain, |_| 1).unwrap(), stream_writer_ipc(&plain));
    }

    /// A stream's rows as one batch (a cut batch reads back as one batch a slice).
    fn rows_in(ipc: &[u8]) -> RecordBatch {
        let batches = decode(ipc).unwrap();
        datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    #[test]
    fn a_big_batch_logged_in_slices_reads_back_with_its_own_row_ids() {
        // (one part is one batch whose fresh ids are one number in the stream's schema, `sys::compact`; cut into row slices,
        // each slice's ids run on from the slices before it, not each from the first: Nexmark's q18 lost rows to the repeats)
        let n = 1003i64;
        let b = mixed(n);
        let b = crate::row_stamps::stamp(&b, 7 << 32).unwrap();
        let logged = crate::row_stamps::compact(&b).unwrap();
        assert!(logged.column_by_name(crate::text::ROW_ID).is_none(), "fresh ids are one number in the log");
        for k in [1usize, 2, 4] {
            let parts = decode_part(&encode_sliced(std::slice::from_ref(&logged), |_| k).unwrap(), None).unwrap();
            assert_eq!(parts.len(), k, "{k} slices");
            let ids: Vec<i64> = parts.iter().flat_map(|p| p.column_by_name(crate::text::ROW_ID).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
            assert_eq!(ids, ((7 << 32)..(7 << 32) + n).collect::<Vec<_>>(), "{k} slices: each row its own id, in order");
        }
    }

    /// A part's slices, each read by itself and the last first, are the batches the part gives whole: the row ids of each, some
    /// columns or all. A part with a dictionary, which its second batch reads too, is one slice, and one cut short is refused as
    /// it is cut or read.
    #[test]
    fn a_parts_slices_are_read_each_by_itself() {
        let logged = crate::row_stamps::compact(&crate::row_stamps::stamp(&mixed(1003), 7 << 32).unwrap()).unwrap();
        let sliced = Bytes::from(encode_sliced(&[logged], |_| 4).unwrap());
        let keys: DictionaryArray<Int32Type> = ["a", "b", "a", "c"].into_iter().collect();
        let coded = RecordBatch::try_from_iter([("s", Arc::new(keys) as ArrayRef)]).unwrap();
        let coded = Bytes::from(encode_sliced(&[coded.clone(), coded.slice(1, 2)], |_| 4).unwrap());
        let some = Schema::new(vec![datafusion::arrow::datatypes::Field::new("s", DataType::Utf8, true)]);
        for (part, slices) in [(&sliced, 4), (&coded, 1)] {
            for only in [None, Some(&some)] {
                let cut = cut(part.clone()).unwrap();
                assert_eq!(cut.len(), slices);
                let mut read: Vec<Vec<RecordBatch>> = cut.into_iter().rev().map(|s| s.batches(only).unwrap().collect::<Result<_>>().unwrap()).collect();
                read.reverse();
                assert_eq!(read.concat(), decode_part(part, only).unwrap());
            }
            let read = |part| cut(part)?.into_iter().map(|s| s.batches(None)?.collect::<Result<Vec<_>>>()).collect::<Result<Vec<_>>>();
            assert!(read(part.slice(..part.len() / 2)).is_err(), "cut short");
        }
    }

    /// A part read in pieces, cut anywhere, gives the slices it gives whole, and another part after it; one cut short is refused.
    #[test]
    fn a_part_read_in_pieces_gives_the_slices_it_gives_whole() {
        let b = mixed(1003);
        let part = |rows: &[RecordBatch]| Bytes::from(encode_ipc(rows).unwrap());
        let parts = [part(&[b.clone(), b.slice(0, 1), b.slice(500, 3)]), part(&[b.slice(7, 90)])];
        let whole: Vec<RecordBatch> = parts.iter().flat_map(|p| part_slices(p.clone(), None).unwrap().map(Result::unwrap)).collect();
        for size in [1, 7, 1000, 1 << 20] {
            let (mut reader, mut read) = (PartReader::default(), vec![]);
            for part in &parts {
                for from in (0..part.len()).step_by(size) {
                    reader.push(part.slice(from..(from + size).min(part.len())), from == 0).unwrap();
                    while let Some(b) = reader.next().unwrap() {
                        read.push(b);
                    }
                }
            }
            reader.end().unwrap();
            assert_eq!(read, whole, "in pieces of {size}");
            reader.push(parts[0].slice(..parts[0].len() / 2), true).unwrap();
            while reader.next().unwrap().is_some() {}
            assert!(reader.push(parts[1].clone(), true).is_err(), "cut short");
        }
    }

    #[test]
    fn slices_read_as_the_whole() {
        let b = mixed(1003);
        let batches = vec![b.clone(), b.slice(0, 1), b.slice(500, 3)];
        let one = encode_sliced(&batches, |_| 1).unwrap();
        assert_eq!(decode(&one).unwrap(), batches);
        for k in [2usize, 3, 4, 2000] {
            let ipc = encode_sliced(&batches, |_| k).unwrap();
            assert_eq!(&ipc[ipc.len() - 8..], &[0xffu8, 0xff, 0xff, 0xff, 0, 0, 0, 0], "{k} slices: the end of the stream");
            assert_eq!(decode(&ipc).unwrap().len(), batches.iter().map(|b| k.min(b.num_rows())).sum::<usize>(), "{k} slices: a batch a slice");
            assert_eq!(rows_in(&ipc), rows_in(&one), "{k} slices");
        }
    }

    /// A big batch's stream stays in the pieces it was compressed in, whole or cut in slices, and they are the stream's bytes in
    /// order; small messages go together, however many they are (ADR-117).
    #[test]
    fn a_big_stream_stays_in_the_pieces_it_was_made_in() {
        let mut x = 7i64;
        let hard = Int64Array::from_iter_values((0..600_000).map(|_| {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            x
        })); // (numbers that don't compress: 4.8 MB)
        let big = RecordBatch::try_from_iter([("k", Arc::new(hard) as ArrayRef)]).unwrap();
        for k in [1, 4] {
            let pieces = encode_pieces(std::slice::from_ref(&big), |_| k, CompressionType::ZSTD).unwrap();
            assert_eq!(pieces.done.iter().filter(|b| b.len() >= Pieces::OWN).count(), k, "a body a slice, as it was compressed");
            let len = pieces.len();
            let bytes = pieces.whole();
            assert!((len, rows_in(&bytes)) == (bytes.len(), big.clone()), "{k} slices");
            assert!(k > 1 || bytes == stream_writer_ipc(std::slice::from_ref(&big)), "whole: StreamWriter's bytes");
        }
        let mut small = Pieces::default();
        (0..100).for_each(|i| small.append(encode_pieces(&[big.slice(i, 1)], |_| 1, CompressionType::ZSTD).unwrap()));
        assert_eq!(small.into_iter().count(), 1, "a flush of small appends is one run of bytes");
    }

    /// Nested columns cut into slices read back as the whole and take about its bytes: arrow-ipc writes a sliced list's,
    /// map's or struct's children for the slice's rows only, not whole in every slice (n times the log's bytes, with
    /// nothing in the decode to show it).
    #[test]
    fn nested_slices_take_their_own_rows() {
        use datafusion::arrow::array::{Int64Builder, ListBuilder, MapBuilder, StringBuilder, StructArray};
        let n = 20_000;
        let mut list = ListBuilder::new(StringBuilder::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for i in 0..n {
            match i % 9 {
                0 => list.append_null(),
                _ => {
                    list.values().append_value(format!("a{i}"));
                    list.values().append_value(format!("b{}", i * 7));
                    list.append(true);
                }
            }
            map.keys().append_value(format!("k{}", i % 13));
            map.values().append_value(i);
            map.append(true).unwrap();
        }
        let field = Arc::new(datafusion::arrow::datatypes::Field::new("s", DataType::Utf8, true));
        let inner = Arc::new(StringArray::from_iter((0..n).map(|i| (i % 4 != 0).then(|| format!("in {i}"))))) as ArrayRef;
        let b = RecordBatch::try_from_iter([
            ("l", Arc::new(list.finish()) as ArrayRef),
            ("st", Arc::new(StructArray::from(vec![(field, inner)])) as ArrayRef),
            ("m", Arc::new(map.finish()) as ArrayRef),
        ])
        .unwrap();
        let batches = vec![b];
        let one = encode_sliced(&batches, |_| 1).unwrap();
        assert_eq!(decode(&one).unwrap(), batches);
        for k in [2usize, 3, 4] {
            let ipc = encode_sliced(&batches, |_| k).unwrap();
            assert_eq!(rows_in(&ipc), rows_in(&one), "{k} slices");
            assert!(ipc.len() * 10 <= one.len() * 11, "{k} slices: {} bytes, whole {}", ipc.len(), one.len());
        }
    }

    #[test]
    fn a_dictionary_is_never_cut() {
        let keys: DictionaryArray<Int32Type> = ["a", "b", "a", "c"].iter().cycle().take(1000).map(|s| Some(*s)).collect();
        let batches = vec![RecordBatch::try_from_iter([("d", Arc::new(keys) as ArrayRef)]).unwrap()];
        assert_eq!(encode_sliced(&batches, |_| 4).unwrap(), encode_sliced(&batches, |_| 1).unwrap());
    }

    thread_local! {
        static NOW: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    /// `kept_ms` by kind and by job: the named window for a job a client named (its name not starting `auto-`), the retry
    /// window for an id that starts `auto-` (a client's own, whatever follows it), for a transaction or a COPY, and for an
    /// engine's commit to an own Iceberg table (`job:rest:`, unless its caller named its job), nothing for the rest.
    #[test]
    fn kept_ms_is_by_kind_and_job() {
        let (named, retry) = (crate::store::retention_ms(), retry_ms());
        assert_eq!(retry, 2 * crate::store::lock_lease().as_secs().max(60) * 1000, "twice the lease, at least a minute");
        assert!(auto_job().starts_with("auto-"));
        assert_eq!(kept_ms(&format!("sql:{}", auto_job()), 0), retry, "a client's own id (log::auto_job)");
        for (producer, kept) in [
            ("sql:orders-7", named),
            ("sql:auto-1", retry),
            ("sql:auto-untilx-1", retry),
            ("sql:auto-until-1", retry),
            ("sql:auto-alice-1", retry),
            ("sql:autos-1", named),
            ("sql:x:auto-y", named),
            ("sql:auto-py-abc-1", retry),
            ("sql:auto-js-9b1deb4d-3b7-4", retry),
            ("txn:job-nightly:orders", named),
            ("txn:job-auto-9:orders", retry),
            ("txn:0123456789abcdef0123456789abcdef:orders", retry),
            ("copy:0123456789abcdef0123456789abcdef", retry),
            ("job:load:{\"folder\":\"f\"}", 0),
            ("job:iceberg:snap", 0),
            ("job:rest:0b7e3a52-4c1d-4f7e-9a3b-2d1e5f6a7b8c:5180331842563001234", retry),
            ("job:rest:0b7e3a52-4c1d-4f7e-9a3b-2d1e5f6a7b8c:0123456789abcdef0123456789abcdef", retry),
            ("job:rest:0b7e3a52-4c1d-4f7e-9a3b-2d1e5f6a7b8c:job:nightly", named),
            ("job:rest:0b7e3a52-4c1d-4f7e-9a3b-2d1e5f6a7b8c:job:auto-9", retry),
            ("job:nightly", named),
            ("job:auto-3", retry),
            ("kafka:topic", 0),
            ("emit:view", 0),
            ("fill:view", 0),
            ("feed:view:0", 0),
            ("py-abc", 0),
            ("@0123456789abcdef0123456789abcdef/py-abc", 0), // (a door's producer's, in a table: `mark_name`)
        ] {
            assert_eq!(kept_ms(producer, 0), kept, "{producer}");
        }
    }

    /// A client's `auto-until<S>-` id keeps its mark to its last resend time S plus the retry window, counted from the
    /// commit: at least the window, 24 hours at most, whatever S says (`store::job_kept`).
    #[test]
    fn kept_ms_follows_the_clients_deadline() {
        let retry = retry_ms();
        let until = |s: u64, now: u64| kept_ms(&format!("sql:auto-until{s}-py-abc-1"), now);
        assert_eq!(client_until("auto-until1700000000-py-abc-1"), Some(1_700_000_000));
        assert_eq!(until(300, 0), 300_000 + retry, "retry_secs 300, committed at once: its deadline, then the window");
        assert_eq!(until(300, 1_000), 299_000 + retry, "committed a second later: the same deadline");
        assert_eq!(until(10, 0), 2 * retry, "a deadline sooner than the window: the window, then the window again");
        assert_eq!(until(10, 500_000), 2 * retry, "a deadline already past: the same");
        assert_eq!(until(u64::MAX / 2, 0), 24 * 60 * 60 * 1000, "a day at most");
    }

}
