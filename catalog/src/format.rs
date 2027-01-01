//! The lake's format (ADR-039): what a binary must understand to read and write a lake.
//!
//! A lake's format is a number in its catalog (`format`: the number and the release that set it).
//! A lake without one is format 0: every lake made before ADR-039, which this build opens as it is.
//! A binary knows the formats up to its `FORMAT` and opens nothing newer (`check`): a lake a newer
//! Pondra wrote is refused, by name, before anything is read or written there, so an older binary
//! started by mistake (a rollback, a machine left behind) never reads one wrongly.
//!
//! A lake moves past format 1 only when something written needs it (`require`), as a Delta table's
//! protocol moves only for a feature it uses: a lake this build opened but used nothing new in
//! still opens in the release before, so going back after an upgrade works for every lake that
//! didn't use what came with it. Even then the format moves only to what every node knows (`raise`
//! keeps it): each node says its release and format on every call to another (`headers`), and the
//! leader keeps what its followers' heartbeats and commit streams said. In a rolling upgrade
//! nothing that needs the new format is written until the last older node has gone; asked for
//! before that, it is refused by name.
use crate::members::Members;
use crate::needs::Need;
use crate::store::{Catalog, Lake};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use std::time::Duration;

/// The newest format this build reads and writes. 2: a materialized view that finishes its answers
/// as it is read (`TableMeta::finish`, ADR-055) or runs its query again (`View::rerun`, ADR-056, 057).
/// 3: the lake's own keys sealed by its master key (`users::Kept`, ADR-058).
/// 4: a grant on another database (`users::On::Database`, `GRANT CLONE ON DATABASE`), which a node
/// from before can't read: it took the lake for one nobody signs in to.
/// 5: an identity provider (`users::Provider`, ADR-074), which a node from before ignores: it takes the
/// provider's tokens for nobody's and, with no other user, the lake for one nobody signs in to.
/// 6: a table's columns kept as one list, each column with its facts (`store::Stored`, redesign 1b,
/// piece 6b), which a node from before can't read (`LISTS`).
/// 7: a materialized view that keeps an average or a variance as its query's own state (`fvar::MEAN_PARTS`, 11-09 audit
/// M11), which a node from before has no function to merge.
/// 8: a file's ranges kept typed (`DataFile::bounds`, redesign step 5, piece 14a), which a node from before drops when it
/// writes the entry again, leaving the file with no ranges (`BOUNDS`).
/// 9: a file's partition spec (`DataFile::spec`, step 5 I3-c), which a node from before drops when it writes the entry
/// again (`SPECS`).
/// 10: a file in another format than Parquet (`DataFile::format`, step 5 piece 15c), which a node from before reads as
/// Parquet (`FORMATS`).
/// 11: a keyed table's history files (`DataFile::until`, `TableMeta::versions`, step 5 I2), which a node from before takes
/// for the table's own files, its old versions and deletes back in its rows (`HISTORY`, 11-30 audit H1).
/// 12: what a table, a view or a schema means, and a view's columns (`TableMeta::about`, `Finish::about`, `Schema::about`,
/// `StoredView::own`, `StoredView::about`: semantic layer S1), which a node from before drops when it writes the entry
/// again (`MEANING`, 12-01 audit M8).
/// 13: a materialized view that moves at a schedule's ticks or after tasks (`Rerun::moves`, M17), which a node from before
/// runs as its tables change and drops when it writes the view's entry again (`MOVES`).
/// 14: an `EMIT FINAL` view's sliding window (`Once::hop`), which a node from before reads as a tumbling one (`WINDOWS`).
/// 15: a suspended materialized view (`Rerun::suspended`, M17), which a node from before keeps running (`SUSPENDED`).
/// 16: a GROUP BY view's groups worked out again in a change's commit, its table's markers (`TableMeta::resets`, M18a),
/// which a node from before would combine as rows (`RESETS`).
/// 17: each file's commits in its table's record (`DataFile::since`, `gone`, `TableMeta::at`: step 14b-3), which a node
/// from before drops when it writes the entry again, so a version of the table told from them would be wrong (`STAMPS`).
/// 18: a materialized view kept by key, each key's newest row (`Rerun::newest`, M10a), or its versions (`Rerun::versions`,
/// scd 0 and 2, M10b), which a node from before runs as a plain rerun, diffing the closed versions away (`KEYED`).
/// 19: a table's checks that keep (EXPECT) or leave out (ON VIOLATION DROP ROW) a row (`TableMeta::expect`, step 9 Q1a),
/// which a node from before writes past, and whose findings an older leader would refuse forever (`RULES`).
/// 20: how each version changed its table and whose it is, in its record (`TableMeta::moved`, `took`, `named`, `logged`:
/// step 14e-3), which a node from before drops when it writes the entry again (`TOLD`, 12-07 audit M3).
/// 21: a table's whole-table rules, each kept as running totals in a hidden table every write commits a row to (step 9 Q1b),
/// which a node from before writes past (`WHOLE_RULES`).
/// 22: a table's FOREIGN KEY checked on each write (`Constraint::on`, step 9 T4: counted, or left out or refused by its ON
/// VIOLATION), which a node from before would write past (`LINKS`).
/// 23: a materialized view kept by key that a RENAME carries with changes still to run (`Rerun::renamed`), which a node from before
/// runs by key and so loses the changes made under the old name (`RENAMED`).
/// 24: a table that took its name after it was made keeps when
/// (`TableMeta::name_since`), which a node from before drops (`NAMED`).
/// 25: a keyed table that views kept from each change follow (`TableMeta::taken_back`), which a node from before drops when it
/// writes the entry again, so its UPDATE, DELETE and upserts would reach those views with no rows taken back (`TAKEN_BACK`).
/// 26: a table that keeps what its columns were filled from (`TableMeta::fed`), which a node from before drops when it writes
/// the entry again, so a copied column would lose the tags it takes from its sources (`FED`).
/// 27: a materialized view's positions keyed by its id (`View::id`, step 11 J5), which a node from before reads under the view's
/// name, and so fills or emits it again, and drops when it writes the view's entry again (`JOB_IDS`).
/// 28: a GROUP BY over joins kept by key (`Rerun::joins` its tables, its ticks from its steps' keys, J8 piece 2), which a
/// node from before runs as windows over a join and refuses at each tick (`JOINED_KEYS`).
/// 29: a table another format keeps (`TableMeta::kept_by`: CREATE TABLE … USING iceberg, I9c, or ALTER TABLE … SET USING iceberg, I12a), or a schema's or the database's default_table_format naming one, which a node from before reads and writes as Pondra's own (`OWN_TABLES`).
/// 30: an own table's INSERT in a transaction (`txn::Commit::own`, I9t), whose pointer's move a leader from before drops unread
/// while it answers COMMIT (`OWN_TXNS`, 12-14 audit H1).
/// 31: a registered table's folder its DROP handed back (`ddl::RELEASED`), which a node from before would sweep as gone, its
/// files another engine's (`RELEASED`).
/// 32: each catalog entry's lasting id (`store::OBJECT_ID`), minted new only from it, which a node from before drops when it
/// writes the entry again, so the next write would mint another and split its history and lineage (`OBJECT_IDS`).
/// 33: a materialized view that keeps a distinct count's sketch (S2-3: `hll_accumulate`, merged by `hll_combine`), which a node
/// from before can't plan, and refuses at each change (`SKETCHES`).
/// 34: who made each commit's rows, on what a follower sends its leader (`txn::Commit::by`, a change's fourth part, W1), which a leader
/// from before refuses whole (`AUTHORS`).
/// 35: a materialized view that keeps a percentile's sketch (S2-4: `approx_percentile_accumulate`, merged by
/// `approx_percentile_combine`), which a node from before can't plan, and refuses at each change (`QUANTILES`).
/// 36: a session's time zone on each slice of its query, and its settings on a change a follower sends its leader (ADR-086):
/// a node from before plans the slice, and a change that names its author, in UTC without a word (`ZONES`).
/// 37: a FOREIGN KEY Pondra enforces (`constraints::links_format`): a node from before says of no row it writes when it read the parent, and
/// takes a parent's row without asking its children (`ENFORCED`).
/// 38: a logged batch's numbers kept packed, which a node from before would read as the numbers (`PACKED`, ADR-108).
/// 39: a database's approval (`protect::Protection::approval`, E3), which a node from before reads the protection without, and
/// would let a project's plan through unapproved (`APPROVAL`).
/// 40: a task's fence (`runs::Task::fence`, ADR-163), which a node from before would run the task without (`FENCED`).
/// 42: a UNIQUE over expressions, or for some of its table's rows (`Constraint::over`, ADR-189), which a node from before would check by
/// columns its rows haven't (`COMPUTED_KEYS`).
pub const FORMAT: u32 = COMPUTED_KEYS;

/// The format whose tables keep their columns as one list (`store::Stored`). A lake moves to it by itself: its leader raises
/// it once every node knows it (`raise`), and a form that leads a lake in memory or a folder alone as it opens (`alone`). The commit sets the
/// format alone: each table's entry becomes its list at its next write (`Catalog::write`), and an entry still in format
/// 5's shape reads as it always did, as every format-5 lake's do.
pub const LISTS: u32 = 6;

/// The format whose files keep their ranges typed (`bounds.rs`). A lake moves to it by itself, as to `LISTS`: once every
/// node knows it, or as a form alone opens a lake no release before has read. Below it a file keeps them as text (`stats`),
/// and a file written before keeps them so until it is rewritten: every reader reads both (`bounds::Ranged`).
pub const BOUNDS: u32 = 8;

/// The format whose tables' columns keep a fixed-size list's size (`answer::fixed_name`: `REAL[3]`, `VECTOR(3)`), which a
/// node from before reads as a list: format 8's, with `BOUNDS`.
pub const FIXED: u32 = 8;

/// The format whose files keep the id of the partition spec they were split by (`DataFile::spec`), which ALTER TABLE … SET
/// (partition_by = …) needs: a node from before drops it when it writes the entry again, and reads every file's part under
/// the table's current spec. Its own number, not format 8's: a node built with format 8 before it would (audit 11-21 M3).
/// A lake moves to it only by `require`, when a table's spec first changes.
pub const SPECS: u32 = 9;

/// The format whose files may be in another format than Parquet (`DataFile::format`), which a node from before reads as
/// Parquet. A lake moves to it only by `require`, when a table's `file_format` first names another.
pub const FORMATS: u32 = 10;
/// The format whose keyed tables may keep the versions their folds and merges let go, in history files of their own
/// (`tier::keeps_past`), which a node from before takes for the table's files. A lake moves to it only by `require`, at the
/// round a keyed table first keeps its past.
pub const HISTORY: u32 = 11;

/// The format whose tables, views and schemas keep what they mean on their own entries (`about.rs`), and views and
/// schemas their questions (`questions.rs`): a node from before reads those entries but drops them when it writes one
/// again, as a leader's tier round writes a table's. A table's columns' meaning is on their records, which format 6
/// (`LISTS`) keeps whole. A lake moves to it only by `require`, when an object's own meaning or a question is first
/// written.
pub const MEANING: u32 = 12;

/// The format whose materialized views may move at a schedule's ticks or after tasks (`SCHEDULE`, `AFTER`: `Rerun::moves`),
/// which a node from before runs as its tables change and drops when it writes the view's entry again. A lake moves to it
/// only by `require`, when such a view is first made.
pub const MOVES: u32 = 13;

/// The format whose `EMIT FINAL` views may slide (`HOP(…)`, `Once::hop`): a node from before reads one as a tumbling window
/// of its slide and writes wrong rows into its table, with no error (12-04 audit M1). A lake moves to it only by `require`,
/// when such a view is first made.
pub const WINDOWS: u32 = 14;

/// The format whose materialized views may be held still (`ALTER MATERIALIZED VIEW … SUSPEND`: `Rerun::suspended`), which a
/// node from before runs on and drops when it writes the view's entry again. A lake moves to it only by `require`, when a
/// view is first suspended.
pub const SUSPENDED: u32 = 15;

/// The format whose merge tables may carry markers (`TableMeta::resets`, `_reset`): a change a GROUP BY view can't take
/// from its rows (a min or max, no count(*), an unsigned sum) works the groups it touched out again, and marks the rows
/// they replace. A node from before reads a marker as a row. A lake moves to it only by `require`, at the first such
/// change.
pub const RESETS: u32 = 16;

/// The format whose tables' records keep each file's commits (`stamps.rs`): a version of the table is the files its commit
/// left, told from the record alone, for another engine's snapshot or a share's version. A node from before drops them when
/// it writes an entry again. A lake moves to it by itself, as to `BOUNDS`: once every node knows it, or as a lake this build
/// makes or a form alone opens (`first`); every entry is stamped from its next write on (`Catalog::write`).
pub const STAMPS: u32 = 17;

/// A materialized view kept by key, each key's newest row (`Rerun::newest`, M10a), or its versions (`Rerun::versions`, scd 0
/// and 2, M10b), which a node from before runs as a plain rerun, diffing the closed versions away; moves only by `require`.
pub const KEYED: u32 = 18;

/// A table's checks that keep (EXPECT) or leave out (ON VIOLATION DROP ROW) a row (`TableMeta::expect`, step 9 Q1a), which a
/// node from before would write past, and the counts and rows their writes commit with, which an older leader can't place;
/// moves only by `require`, as its first such check is made.
pub const RULES: u32 = 19;

/// The format whose tables' records say how each version changed the table and whose it is (`stamps::stamp`): a compaction
/// (`TableMeta::moved`, Iceberg's `replace`, Delta's `dataChange: false`), rows taken out (`took`), another engine's own id
/// for the version it made (`named`) and the version's place in the log (`logged`), from which Iceberg and Delta readers
/// are served (step 14e-3; the `i/` and `x/` state before it is read no more). A node from before drops them when it writes
/// an entry again, so an incremental reader would take a compaction's rewritten rows for new ones and an engine wouldn't
/// find the snapshot it made (12-07 audit M3). A lake moves to it by itself, as to `STAMPS`, and only then are they
/// written: below it each version reads as an append or an overwrite, numbered by its commit.
pub const TOLD: u32 = 20;

/// A table's whole-table rules (`EXPECT (sum(amount) >= 0)`, step 9 Q1b), each kept as running totals in a hidden table
/// (`rules::whole::table`) that every write of the table commits a row to, which a node from before would write past;
/// moves only by `require`, as its first such rule is made.
pub const WHOLE_RULES: u32 = 21;

/// A table's FOREIGN KEY checked on each write (`Constraint::on`, step 9 T4: counted, or ON VIOLATION DROP ROW | FAIL), which a
/// node from before would write past; moves only by `require`, as its first such key is made (`constraints::links_format`).
/// (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const LINKS: u32 = 22;

/// The format whose materialized views kept by key may be carried by a RENAME with changes still to run (`Rerun::renamed`: each key
/// is worked out once on the next run), which a node from before runs by key and drops the rename's mark when it writes the view's
/// entry again, losing the changes made under the old name. A lake moves to it only by `require`, when such a view is carried.
pub const RENAMED: u32 = 23;

/// The format whose tables may keep when they took the name they have (`TableMeta::name_since`: a rename, a swap, a clone,
/// an UNDROP, a branch's REFRESH, a transaction's CREATE TABLE named at its COMMIT), which a node from before drops when it
/// writes the entry again, so the log's readers would read another table's rows under the name. A lake moves to it only by
/// `require`, at the first such stamp.
pub const NAMED: u32 = 24;

/// The format whose keyed tables may be followed by views kept from each change (`TableMeta::taken_back`, keyed views B): the
/// leader hands those views the rows each UPDATE, DELETE or upsert replaces. A node from before drops the flag when it writes
/// the table's entry again, and carries the table's changes out by itself, leaving the views counting rows that are gone. A
/// lake moves to it only by `require`, as the first such view is made (`views::made`).
/// (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const TAKEN_BACK: u32 = 25;

/// The format whose tables may keep what their columns were filled from (`TableMeta::fed`, `column_lineage::keep`), so a copied
/// column takes its sources' tags (`pii` among them). A node from before drops it when it writes the entry again, and the copy
/// would show untagged until the next write that feeds it (12-10 audit L5). A lake moves to it only by `require`, as a table's
/// first such column is kept; below it none is kept, and no write is refused.
/// (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const FED: u32 = 26;

/// The format whose materialized views have an id their positions are keyed by (`View::id`: `{kind}:{id}` marks, `w/{id}`), so a
/// rename moves none. A node from before reads them under the view's name, finds none, and fills, emits or joins the view again.
/// A lake moves to it only on first use: a view made once every node knows it (`reached_now`; one made while a node doesn't has no
/// id, and its name stands in, as for every view made before), or a view made before renamed (`require`: its old name becomes
/// its id). (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const JOB_IDS: u32 = 27;

/// The format whose materialized views may be a GROUP BY over joins kept by key (J8 piece 2: `rerun::by_steps`), which a
/// node from before runs through `touched_in`, refusing each tick. A lake moves to it only by `require`, as such a view is
/// made (`rerun::create`); below it none is made, and the same view is made whole where it moves with every commit.
/// (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const JOINED_KEYS: u32 = 28;

/// The format whose tables another format keeps (I9c: `CREATE TABLE … USING iceberg`, `TableMeta::kept_by`), and stored non-Pondra
/// defaults (`ddl::own_default`), which a node from before reads and writes as Pondra's own. A lake moves to it only by `require`,
/// at the first CREATE TABLE … USING iceberg (`write::kept_refused` on the node, `write::kept_first` on the leader), or ALTER TABLE … SET USING iceberg (`ddl::give_out`, on the leader), and as such a
/// default is stored. (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const OWN_TABLES: u32 = 29;

/// The format whose transactions write own tables (I9t: `txn::Commit::own`, each one's pointer moved at COMMIT). A leader from
/// before it but after step 10 takes such a commit by `Commit::kept`'s route and drops `own` unread: the rows never land, and
/// the client is told COMMIT (12-14 audit H1). A lake moves to it only by `require`, at a transaction's first INSERT into an
/// own table (`txn::own_kept`, through `write::raised`: a follower only finds it raised). (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main
/// moved first.)
pub const OWN_TXNS: u32 = 30;

/// The format whose folders a registered table's DROP without PURGE hands back (`ddl::RELEASED`: its files are another engine's,
/// kept). A node from before would sweep such a folder as gone, deleting another engine's files. A lake moves to it only by
/// `require`, at a drop's expiry (`tier::expire_with`), when one is handed back. (Main's FORMAT + 1 when it rides: renumbered with
/// FORMAT and tools/upgrade_check.py if main moved first.)
pub const RELEASED: u32 = 31;

/// The format whose catalog entries carry a lasting id (`store::OBJECT_ID`), minted new only at this format: a node from before
/// drops it when it writes the entry again, and the next write would mint another, splitting its history and lineage. A lake moves
/// to it by itself once every node knows it (`by_itself`). (Main's FORMAT + 1 when it rides: renumbered with FORMAT and
/// tools/upgrade_check.py if main moved first.)
pub const OBJECT_IDS: u32 = 32;

/// The format whose materialized views keep a distinct count's sketch (S2-3: `approx_distinct` kept as `hll_accumulate`, merged
/// by `hll_combine` and read by `hll_estimate`; a view of `hll_accumulate` or `hll_combine` itself), which a node from before
/// can't plan: it refuses each change such a view reads. A lake moves to it only as such a view is made, once every node knows
/// it (`views::made_body`, `reached`); below it the view is made as before, its query run again. (Main's FORMAT + 1 when it
/// rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const SKETCHES: u32 = 33;

/// The format whose followers name who made a commit's rows on the requests they send their leader (`log::By`, W1): a leader
/// from before refuses such a transaction's commit or change whole, so a follower sends one only once the lake is here
/// (`write::to_leader`). A lake moves to it by itself once every node knows it (`by_itself`), and a new lake starts there.
/// (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const AUTHORS: u32 = 34;

/// The format whose materialized views keep a percentile's sketch (S2-4: `approx_percentile_cont` and `approx_median` kept as
/// `approx_percentile_accumulate`, merged by `approx_percentile_combine` and read by `approx_percentile_estimate`; a view of the
/// sketches themselves), which a node from before can't plan. A lake moves to it only as such a view is made, as to `SKETCHES`.
/// (Main's FORMAT + 1 when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const QUANTILES: u32 = 35;

/// The format whose every node plans a query's slice in the time zone it says (`spmd::Slice::zone`) and a change by the
/// settings it says (`change::Asked::settings`, the zone among them; ADR-086). A node from before ignores a slice's zone, so its
/// share of a GROUP BY is by UTC's days, and skips a change's beside its author's name (with none named, it refuses it): so a zoned session's queries spread
/// (`spmd::keeps_session`), and a change says its settings (`write::change_for`), only once the lake is here. Not `AUTHORS`,
/// which builds of main had before either was said. A lake moves to it by itself, as to `AUTHORS`, and a new lake starts there.
/// (Main's FORMAT + 1 when it rides: this one number, with tools/upgrade_check.py's ZONES and tools/forms_check.py's FIRST.)
pub const ZONES: u32 = 36;

/// The format whose tables hold FOREIGN KEYs that Pondra enforces (`TableMeta::kept_for`, `Part::parents`, `Flush::lets_go`): a node
/// from before drops the parent's mark when it writes the entry again, and writes either side with no word to the other. A lake moves
/// to it only by `require`, at the first such key (`constraints::links_format`). (Main's FORMAT + 1 when it rides: renumbered with
/// FORMAT and tools/upgrade_check.py if main moved first.)
pub const ENFORCED: u32 = 37;

/// The format whose logs keep a batch's numbers packed (ADR-108): a batch of 1,024 rows or more is written with each column that holds
/// in fewer bytes as its distances from its least, and the type it had in the field's metadata (`packed_rows`), which a node from before
/// would read as the numbers (a 16-byte decimal as a 4-byte distance). So a log is packed only once the lake is here, and a node cut
/// off while the others raised the format could read the distances as numbers for up to about a second, until `watch` stops it, as for
/// every format. A lake moves to it by itself, as to `ZONES`, and a new lake starts there.
/// (Main's FORMAT + 1 when it rides: this one number, with tools/upgrade_check.py's PACKED and tools/forms_check.py's FIRST.)
pub const PACKED: u32 = 38;

/// The format whose lake keeps a database's approval (E3): a project's plan waits for an APPROVE holder before an apply makes
/// it. A node from before reads the protection without it, and would let such a plan through. A lake moves to it only by
/// `require`, when an approval is first set (`protect::set_approval`); a new lake starts at `PACKED`, as it did.
pub const APPROVAL: u32 = 39;

/// The format whose tasks may hold a project's fence (ADR-163): what each run may change. A node from before would skip it and
/// run the task unfenced. A lake moves to it only by `require`, when such a task is first made (`runs::create_task`).
pub const FENCED: u32 = 40;

/// The format whose views fed by a topic may be suspended (ADR-200): a clone's are, until `RESUME`. A node from before would skip
/// it and read the topic. A lake moves to it only by `require`, when one is first suspended (`views::hold_feed`, a clone, a feed made in one).
pub const HELD_FEEDS: u32 = 41;

/// The format whose tables may hold a UNIQUE over expressions or for some of their rows (`CREATE UNIQUE INDEX … ON t (lower(email)) WHERE …`,
/// `Constraint::over`, ADR-189). A node from before finds no column by a computed one's name and refuses each write, and drops what the UNIQUE
/// reads when it writes the entry again. A lake moves to it only by `require`, at the first such UNIQUE (`over::format`). (Main's FORMAT + 1
/// when it rides: renumbered with FORMAT and tools/upgrade_check.py if main moved first.)
pub const COMPUTED_KEYS: u32 = 42;

/// Does a table made in this lake now keep a fixed-size list's size (`FIXED`)? A lake this process made does from its first
/// statement: no release before has read it, and it starts at `FIXED` (`first`), which `raise` or `alone` commits as it
/// opens, a moment after a program's or a page's first CREATE TABLE may come.
pub async fn fixed(lake: &Lake) -> Result<bool> { Ok((lake.format.made && first() >= FIXED) || of(&lake.cat).await?.format >= FIXED) }

/// Does a file written in this lake now keep its ranges typed (`BOUNDS`)?
pub async fn typed(lake: &Lake) -> Result<bool> { Ok(of(&lake.cat).await?.format >= BOUNDS) }

/// The format every lake gets without asking: the mark itself (`raise`).
const BASE: u32 = 1;

/// `FORMAT`, unless a test says otherwise (`PONDRA_TEST_FORMAT`: a build of a later or an earlier format). The
/// process's, not a node's: the build is the process's, and a test pretends to be another build.
pub fn known() -> u32 {
    static KNOWN: std::sync::LazyLock<u32> = std::sync::LazyLock::new(|| crate::env::or("PONDRA_TEST_FORMAT", FORMAT));
    *KNOWN
}
/// This build's release (`node_state::BUILD`).
pub const VERSION: &str = crate::node_state::BUILD;
/// The catalog key that holds it.
pub const KEY: &str = "format";

/// The format's record in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: KEY, owner: "format", holds: "the lake's format: what a node must read to open it" }];
/// What a node says of itself on every call to another: the release it says it runs (`NodeState::release`, which its plans
/// follow: `VERSION` unless its host says another), and the newest format it knows.
pub fn headers(release: &str) -> [(&'static str, String); 2] { [("x-pondra-version", release.into()), ("x-pondra-format", known().to_string())] }

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Stamp {
    pub format: u32,
    #[serde(default)]
    pub by: String, // the release that set it
}

/// The lake's format (0: made before there was one).
pub async fn of(cat: &Catalog) -> Result<Stamp> { Ok(cat.get::<Stamp>(KEY).await?.unwrap_or_default()) }

/// Is the lake at `AUTHORS`, whose every node reads who asked for a request? No when its format can't be read.
pub async fn at_authors(cat: &Catalog) -> bool { of(cat).await.is_ok_and(|s| s.format >= AUTHORS) }

/// Is the lake at `ZONES`, whose every node reads the time zone of a slice's session, and a change's with its other settings?
/// No when its format can't be read.
pub async fn at_zones(cat: &Catalog) -> bool { of(cat).await.is_ok_and(|s| s.format >= ZONES) }

/// Is the lake at `PACKED`, whose every node reads a logged batch's packed numbers (`packed_rows`)? No when its format can't be read.
pub async fn at_packed(cat: &Catalog) -> bool { of(cat).await.is_ok_and(|s| s.format >= PACKED) }

/// A lake written by a newer Pondra than this one.
#[derive(Debug)]
pub struct Newer {
    pub url: String,
    pub stamp: (u32, String),
}

impl std::fmt::Display for Newer {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let (n, by) = &self.stamp;
        write!(f, "{} is a lake of format {n}, written by Pondra {by}; this is Pondra {VERSION}, which knows formats up to {}: run Pondra {by} or newer here", self.url, known())
    }
}

impl std::error::Error for Newer {}

/// What this process holds of a lake's format beside its record: the lake's own (`Lake::format`), never one for the node
/// or the process, since a process holds lakes side by side (an attached one, `serve --lakes`, a backup it takes, a
/// program's two), and what one lake is says nothing of another (invariant 301).
#[derive(Default)]
pub struct Held {
    /// Did this process make the lake (open it to write with nothing ever committed there)? No release older than this
    /// build has read it.
    made: bool,
    /// What `raise` saw, or on a follower what its leader said of it (`watch`): 0 when neither runs for the lake here, 1 while
    /// it takes its first look, then the newest format every node knows, plus 2.
    ready: AtomicU32,
    /// One commit of the format at a time (`set`).
    one: tokio::sync::Mutex<()>,
    /// The lake's commit streams open to other nodes, by the format each knows (`Streamed`; read-only nodes don't
    /// heartbeat: their stream is how the leader knows they are there).
    streams: Streams,
}

/// Open commit streams by the format each knows: a count of each.
type Streams = Arc<std::sync::Mutex<std::collections::BTreeMap<u32, usize>>>;

/// Did this process make the lake? (No release older than this build has read it.)
pub fn made(lake: &Lake) -> bool { lake.format.made }

impl Held {
    /// The format a lake this process made starts at (`first`), which what it writes may take as the lake's before its stamp
    /// says so (`store::Catalog::at_least`); 0 for a lake made before.
    pub(crate) fn starts(&self) -> u32 { if self.made { first() } else { 0 } }

    /// The oldest format a node streaming the lake's commits knows (`Streamed`), if one streams them now.
    pub fn streamed(&self) -> Option<u32> { self.streams.lock().unwrap().keys().next().copied() }
}

/// Refuse a lake newer than this build; what this process holds of its format otherwise, made here or not.
pub async fn check(cat: &Catalog, url: &str, writer: bool) -> Result<Held> {
    let s = of(cat).await?;
    anyhow::ensure!(s.format <= known(), Newer { url: url.into(), stamp: (s.format, s.by) });
    let made = writer && cat.get::<u64>("c").await?.is_none(); // (every commit writes `c`)
    Ok(Held { made, ..Held::default() })
}

/// Commit the lake's format, one at a time and never back: a lake this process made gets the mark
/// (`raise`) while its keys may already have moved it on (`require`).
pub async fn set(lake: &Lake, to: u32) -> Result<()> {
    let _one = lake.format.one.lock().await;
    if of(&lake.cat).await?.format >= to {
        return Ok(());
    }
    let stamp = Stamp { format: to, by: VERSION.into() };
    lake.cat.commit(vec![(KEY.into(), serde_json::to_vec(&stamp).expect("json"))], &[]).await?;
    lake.node.life.say(&format!("the lake is format {to} now (Pondra {VERSION})"));
    Ok(())
}

/// Leader: before writing something an older release would read wrongly (`what`), move the lake to
/// format `n`, or refuse by name while a node that doesn't know `n` runs. A leader that only just
/// took over looks first (`raise`, 10 s at most); a process that leads without `raise` (a `pondra
/// sql` leading for a moment: nobody else is there) moves it as far as this build knows.
pub async fn require(lake: &Lake, n: u32, what: &str) -> Result<()> { ask(lake, n, what, Duration::from_secs(15)).await }

/// `require`, without waiting for a leader that only just took over to look: refused then, for a caller that asks again
/// later (a keyed table's making, which a statement waits for: its tier rounds ask again, `tier::past_from_making`).
pub async fn require_now(lake: &Lake, n: u32, what: &str) -> Result<()> { ask(lake, n, what, Duration::ZERO).await }

/// `require` for a leader's own upkeep, which does without what it can't have yet but must tell "not now" from "can't
/// tell": whether the lake is at format `n` (moved to it now), false while a node of this cluster runs a release that
/// knows only an older one, and an error when that can't be told (the catalog unread, or a leader that only just took
/// over and hasn't looked in 15 s). A caller that lets something go on false must not on an error (12-01 audit H2: a
/// keyed table's past was let go for a leader's first seconds, and later read as whole).
pub async fn reached(lake: &Lake, n: u32) -> Result<bool> {
    match look(lake, n, Duration::from_secs(15)).await? {
        Look::At => Ok(true),
        Look::May => set(lake, n).await.map(|_| true),
        Look::Older(_) => Ok(false),
        Look::NotYet => anyhow::bail!("the lake's format: this leader hasn't looked at its nodes' releases yet"),
    }
}

/// `reached` without waiting for a leader that only just took over to look: false then too, as while a node of this cluster
/// knows only an older format (the lake is below `n` either way), and an error when the catalog can't be read (a new view's
/// id, `views::new_id`: one made without an id is keyed by its name, which only a lake below `n` may have).
pub async fn reached_now(lake: &Lake, n: u32) -> Result<bool> {
    match look(lake, n, Duration::ZERO).await? {
        Look::At => Ok(true),
        Look::May => set(lake, n).await.map(|_| true),
        Look::Older(_) | Look::NotYet => Ok(false),
    }
}

/// `require` from whichever member reads what needs format `n` and sends it to the leader. The leader moves the lake as it keeps
/// it (its own `require`). A follower's catalog is read-only: it only finds out that every node knows `n`, as its leader's
/// answers say (`watch`), since a leader of an older release would keep what it was sent without the part it can't read.
pub async fn require_ahead(lake: &Lake, n: u32, what: &str) -> Result<()> {
    if lake.cat.is_writer() {
        return require(lake, n, what).await;
    }
    match look(lake, n, Duration::from_secs(15)).await? {
        Look::At => Ok(()),
        Look::Older(ready) => Err(behind(n, what, ready)),
        Look::May if lake.format.ready.load(std::sync::atomic::Ordering::Relaxed) != 0 => Ok(()),
        // (nobody told this node what the others know: a guest, or a follower whose leader is from before it said so)
        _ => anyhow::bail!("{what} needs the lake at format {n}, and this node can't tell whether every node knows it: make the first one through the lake's leader"),
    }
}

async fn ask(lake: &Lake, n: u32, what: &str, wait: Duration) -> Result<()> {
    let ready = match look(lake, n, wait).await? {
        Look::At => return Ok(()),
        Look::May => return set(lake, n).await,
        Look::Older(ready) => ready,
        Look::NotYet => 0, // (refused, never guessed)
    };
    Err(behind(n, what, ready))
}

/// The refusal of `what` while a node knows only format `ready`.
fn behind(n: u32, what: &str, ready: u32) -> anyhow::Error {
    anyhow::anyhow!(
        "{what} needs the lake at format {n}, and a node of this cluster runs a Pondra that knows only format {ready}: once every node runs Pondra {VERSION} or newer, ask again (the lake stays as it is, so the release before still opens it)"
    )
}

/// What a leader may do with the lake's format (`look`).
enum Look {
    /// It is at it already.
    At,
    /// Move to it: every node knows it.
    May,
    /// Stay below it: a node knows only this one.
    Older(u32),
    /// Can't tell: no look at the nodes' releases came in time (`raise`).
    NotYet,
}

/// Whether the lake may be at format `n`, waiting up to `wait` for a leader's first look at its nodes (`raise`).
async fn look(lake: &Lake, n: u32, wait: Duration) -> Result<Look> {
    use std::sync::atomic::Ordering::Relaxed;
    if of(&lake.cat).await?.format >= n {
        return Ok(Look::At);
    }
    let started = crate::clock::Instant::now();
    while lake.format.ready.load(Relaxed) == 1 && started.elapsed() < wait {
        tokio::time::sleep(Duration::from_millis(100)).await; // (the first look: `raise`)
    }
    Ok(match lake.format.ready.load(Relaxed) {
        1 => Look::NotYet,
        r => match if r == 0 { known() } else { r - 2 } {
            ready if n <= ready => Look::May,
            ready => Look::Older(ready),
        },
    })
}

/// A heartbeat's answer: each live member's release, as JSON (`Cluster::releases`), which a follower spreads its queries by
/// (`Members::alike`). A header, so a follower of an older release reads the answer's body as it always did.
pub const RELEASES_HEADER: &str = "x-pondra-releases";

/// A beat says what its member offers that its members may lack (`needs::reported`): its words, joined by `,` (`offers_header`).
pub const OFFERS_HEADER: &str = "x-pondra-offers";

/// A heartbeat's answer: each live member's offers, as JSON of their words (`Cluster::offers`), which a follower reads
/// beside its releases (`offers_of`). A header, as `RELEASES_HEADER` is.
pub const OFFERS_OF_HEADER: &str = "x-pondra-offers-of";

/// A member's reported facts as a beat's header value (`OFFERS_HEADER`).
pub fn offers_header(reported: &[Need]) -> String { reported.iter().map(|n| n.word()).collect::<Vec<_>>().join(",") }

/// The facts a beat says (`OFFERS_HEADER`); a word this build doesn't know is skipped. None or empty: none.
pub fn offers_said(headers: &http::HeaderMap) -> Vec<Need> {
    headers.get(OFFERS_HEADER).and_then(|v| v.to_str().ok()).unwrap_or_default().split(',').filter_map(Need::named).collect()
}

/// Each live member's offers as JSON of their words (`OFFERS_OF_HEADER`, and `/stats`' `offers`).
pub fn offers_json(offers: &std::collections::BTreeMap<String, Vec<Need>>) -> serde_json::Value {
    let words = |o: &Vec<Need>| serde_json::Value::from(o.iter().map(|n| n.word()).collect::<Vec<_>>());
    serde_json::Value::Object(offers.iter().map(|(a, o)| (a.clone(), words(o))).collect::<serde_json::Map<String, serde_json::Value>>())
}

/// The offers a leader's answer says (`OFFERS_OF_HEADER`): None where it says none (an older leader).
pub fn offers_of(headers: &http::HeaderMap) -> Option<std::collections::BTreeMap<String, Vec<Need>>> {
    let words: std::collections::BTreeMap<String, Vec<String>> = serde_json::from_slice(headers.get(OFFERS_OF_HEADER)?.as_bytes()).ok()?;
    Some(words.into_iter().map(|(a, w)| (a, w.iter().filter_map(|w| Need::named(w)).collect())).collect())
}

/// A heartbeat's answer: the newest format every node knows (`Held::ready`), which a follower asks before it sends the leader
/// what needs one (`require_ahead`). Empty while the leader hasn't looked yet.
pub const LEAST_HEADER: &str = "x-pondra-least-format";

/// What a leader's answer says of it (`LEAST_HEADER`).
pub fn least_header(lake: &Lake) -> String {
    match lake.format.ready.load(std::sync::atomic::Ordering::Relaxed) {
        0 | 1 => String::new(),
        r => (r - 2).to_string(),
    }
}

/// What a leader's answer said (`least_header`): None where it said nothing (an older leader, or one that hasn't looked yet).
pub fn least_said(headers: &http::HeaderMap) -> Option<u32> { headers.get(LEAST_HEADER)?.to_str().ok()?.parse().ok() }

/// The newest format a node knows, from what it said (`headers`; a node that says nothing is from
/// before formats: 0).
pub fn said(headers: &http::HeaderMap) -> (String, u32) {
    let get = |k: &str| headers.get(k).and_then(|v| v.to_str().ok()).map(str::to_string);
    (get("x-pondra-version").unwrap_or_default(), get("x-pondra-format").and_then(|f| f.parse().ok()).unwrap_or(0))
}

/// Held by a commit stream of a lake for as long as it is open: the node at its other end knows `format` (`Held::streams`).
pub struct Streamed(Streams, u32);

impl Streamed {
    pub fn to(lake: &Lake, format: u32) -> Streamed {
        let streams = lake.format.streams.clone();
        *streams.lock().unwrap().entry(format).or_default() += 1;
        Streamed(streams, format)
    }
}

impl Drop for Streamed {
    fn drop(&mut self) {
        let mut s = self.0.lock().unwrap();
        if let Some(n) = s.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                s.remove(&self.1);
            }
        }
    }
}

/// Leader: keep what every node knows for `require`, and give a lake without a format the mark
/// (`BASE`) once every node knows it. It first waits out two leases, so that every follower alive
/// has said what it knows, then looks every 10 s. A lake this process made has the mark at once,
/// and every node knows this build's format until one says otherwise: no node older than it has
/// read it. A migration, when a format needs one, goes in the commit that sets it.
pub fn raise(lake: Arc<Lake>, members: Arc<dyn Members>) {
    use std::sync::atomic::Ordering::Relaxed;
    let node = lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let mut marked = false;
        if lake.format.made {
            lake.format.ready.store(known() + 2, Relaxed);
            marked = set(&lake, first()).await.map_err(|e| eprintln!("the lake's format: {e:#}")).is_ok();
        } else {
            lake.format.ready.store(1, Relaxed); // (looking: `require` waits for it)
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
        loop {
            let streamed = lake.format.streamed();
            let ready = [Some(known()), members.least_known(), streamed].into_iter().flatten().min().unwrap_or_default();
            lake.format.ready.store(ready + 2, Relaxed);
            if !marked && ready >= BASE {
                let done = match of(&lake.cat).await {
                    Ok(s) if s.format >= BASE => Ok(()),
                    Ok(_) => set(&lake, BASE).await,
                    Err(e) => Err(e),
                };
                marked = done.map_err(|e| eprintln!("the lake's format: {e:#}")).is_ok();
            }
            if ready >= LISTS {
                let to = by_itself(ready); // (each format up to it: what every node knows)
                if let Err(e) = set(&lake, to).await {
                    eprintln!("the lake's format {to}: {e:#}");
                }
            }
            if known() > FORMAT {
                // (a build posing as a later one, `PONDRA_TEST_FORMAT`: it writes what needs it)
                let _ = require(&lake, known(), "this test build").await;
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
}

/// The format a lake this build makes starts at: its files' typed ranges (`BOUNDS`, and with them its tables' column lists)
/// at once, since no release older than this build has read it (the mark alone, `BASE`, for a test posing as a build from
/// before the lists).
fn first() -> u32 { if known() >= LISTS { by_itself(known()) } else { BASE } }

/// The newest format a lake moves to by itself once every node knows `ready` (at least `LISTS`): `PACKED` once every node knows
/// it, `ZONES` once they know that, `AUTHORS` once they know that, `OBJECT_IDS` once they know that, `TOLD` once they know that, `STAMPS` once they know that,
/// else `BOUNDS` at most. The formats between move only by `require`, when something needs one, unless one of these takes the
/// lake past them (`AUTHORS` takes it past `SKETCHES`, `ZONES` past `QUANTILES`): then every node knows them too.
fn by_itself(ready: u32) -> u32 {
    match ready {
        r if r >= PACKED => PACKED,
        r if r >= ZONES => ZONES,
        r if r >= AUTHORS => AUTHORS,
        r if r >= OBJECT_IDS => OBJECT_IDS,
        r if r >= TOLD => TOLD,
        r if r >= STAMPS => STAMPS,
        r => r.min(BOUNDS),
    }
}

/// A form that leads its lake alone, with no leader's loop (`pondra sql`, a program's node): a lake in memory, or one this
/// process made in a local folder, moves to where a lake this build makes starts (`first`) as it opens, in one small commit.
/// No release before this build has read either. A folder's lake made before doesn't, nor a bucket's: a node of a release
/// before may serve it again (a folder's after a restart, a bucket's cluster at once: its followers, which this form can't
/// hear in a leader gap), and it would stop (11-07 audit L2: one `pondra sql` raised a folder for good, so a 0.80 server
/// was refused it). Such a lake moves on only by its server's leader, which knows its nodes' releases (`raise`), or by
/// `require`, for what needs the lists; until then its entries keep format 5's shape, which every reader reads.
pub async fn alone(lake: &Lake) -> Result<()> {
    if known() >= LISTS && moves_alone(&lake.url, lake.format.made) {
        set(lake, first()).await?;
    }
    Ok(())
}

/// Does a form alone move the lake at `url` on (`alone`): one in this process's memory, or in a local folder when this
/// process made it (`made`), never one in a bucket?
fn moves_alone(url: &str, made: bool) -> bool {
    match crate::store::place(url) {
        Ok(crate::store::Place::Memory) => true,
        Ok(crate::store::Place::Folder) => made,
        _ => false,
    }
}

/// A node that isn't the leader: stop if the lake moves past what this build knows. (It can't,
/// unless this node was cut off while the others agreed, `raise`, or it started on such a lake
/// before its catalog view held the format: it holds it once caught up, invariant 197.) A follower also keeps what its
/// leader says every node knows (`Members::least_known`), which `require_ahead` waits for from the start.
pub fn watch(lake: Arc<Lake>, members: Arc<dyn Members>) {
    use std::sync::atomic::Ordering::Relaxed;
    let node = lake.node.clone();
    lake.format.ready.store(u32::from(!members.reader()), Relaxed); // (a reader is told nothing, and sends nothing)
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        loop {
            if let Some(n) = members.least_known() {
                lake.format.ready.store(n + 2, Relaxed);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            if let Err(e) = check(&lake.cat, &lake.url, false).await {
                if e.downcast_ref::<Newer>().is_some() {
                    return lake.node.life.stop(format!("{e}"));
                }
            }
        }
    });
}

/// As if this process hadn't made the lake (a test's lake of a build before: its entries' ids are minted only once its stamp
/// says `OBJECT_IDS`, `store::Minting`).
#[cfg(any(test, feature = "testing"))]
pub fn as_if_made_before(lake: &Lake) { lake.cat.made_at.store(0, std::sync::atomic::Ordering::Relaxed) }

/// As if a node of this lake's cluster knew only format `n` (a test's node of a release before: `require` refuses past it).
#[cfg(any(test, feature = "testing"))]
pub fn as_if_a_node_knew(lake: &Lake, n: u32) { lake.format.ready.store(n + 2, std::sync::atomic::Ordering::Relaxed) }

#[cfg(test)]
mod tests {
    use super::*;

    /// A form alone raises a lake in memory, and one it made in a folder; never a folder's made before, nor a bucket's
    /// (`alone`).
    #[test]
    fn a_form_alone_raises_only_a_lake_no_release_before_has_read() {
        assert!(moves_alone("memory://7", false) && moves_alone("/home/me/lake", true) && moves_alone("C:\\lakes\\one", true));
        assert!(!moves_alone("/home/me/lake", false) && !moves_alone("C:\\lakes\\one", false));
        for bucket in ["s3://bucket/lake", "gs://b/l", "az://c/l", "abfss://c@a.dfs.core.windows.net/l"] {
            assert!(!moves_alone(bucket, true) && !moves_alone(bucket, false), "{bucket}");
        }
    }

    /// A lake moves by itself to `ZONES` once every node knows it, `AUTHORS` or `OBJECT_IDS` once they know only that much: a node
    /// built from main, which knows `AUTHORS` and reads no slice's zone, holds the lake below `ZONES` (`by_itself`).
    #[test]
    fn a_lake_moves_to_the_newest_format_every_node_knows() {
        assert_eq!((by_itself(OBJECT_IDS), by_itself(SKETCHES), by_itself(AUTHORS), by_itself(QUANTILES), by_itself(ZONES), by_itself(PACKED)), (OBJECT_IDS, OBJECT_IDS, AUTHORS, AUTHORS, ZONES, PACKED));
    }

}
