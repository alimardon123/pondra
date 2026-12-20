//! Streaming SQL tasks: run `sql` over the NEW rows of `source` whenever some are committed, and
//! append the result to `target` (created from the query's output if missing). `sql` may join
//! any lake table, including `target` itself: that's how general stateful tasks work. With a
//! `key`, the target is an upsert table holding the task's state, readable by SQL.
//! (Aggregations are simpler and faster as inline views; tasks are for everything else.)
//!
//! Progress is a producer sequence: a run over segments (done, hwm] appends with seq `hwm` and
//! `prev = done`, so output and progress commit together (exactly-once), and a run computed
//! from a stale view is rejected (compare-and-swap) and simply retried.
//!
//! Distributed state: `shards` splits a task by the hash of `shard_by`; shard `s` runs on the
//! live node that owns it by key range (`place::Shards`) and only ever touches its own keys, so shards never conflict.
use crate::log::Src;
use crate::query::{over, session_for};
use crate::answer::schema;
use crate::store::*;
use crate::records::Of;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::hash_utils::{create_hashes, RandomState};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone)]
pub struct Task {
    pub source: String,
    pub target: String,
    pub sql: String,
    #[serde(default)]
    pub key: Vec<String>, // target primary key: makes the target an upsert (state) table
    #[serde(default = "one")]
    pub shards: u32,
    #[serde(default)]
    pub shard_by: Option<String>, // required when shards > 1
    /// The target's columns its rows fill, first to last, once the target's columns moved (`ddl::keep_readers`): the
    /// ones they filled before, by name from then on. None: SQL's first ones, in SQL's order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
    /// The lake's last commit as it was made (`create`, whatever its JSON said): its runs read only later ones, so a row of
    /// the run log of a task of this name started at a commit past it is this one's (`runs::visible`, 12-12 audit L6).
    /// None: made before that, its rows matched by name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub made: Option<u64>,
}

fn one() -> u32 { 1 }

impl Task {
    /// The task with its source and target through `name_of`, and its `sql` through `edit` (None: None), for a RENAME of the
    /// tables it names (`ddl::carried_readers`). Its key, shards and columns are columns, and stay as they are.
    pub(crate) fn tables_renamed(&self, edit: &dyn Fn(&str) -> Option<String>, name_of: &dyn Fn(&str) -> String) -> Option<Task> {
        Some(Task { source: name_of(&self.source), target: name_of(&self.target), sql: edit(&self.sql)?, ..self.clone() })
    }
}

/// A streaming task (`Task`), by name: its query and where it has read to.
pub const STREAMS: Of<Task> = Of::new("k/");
pub fn task_key(name: &str) -> String { STREAMS.key(name) }

/// The streaming tasks' records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: STREAMS.prefix, owner: "tasks", holds: "a streaming task: its query and where it has read to (task_key)" }];

/// The producer names that carry a task's progress, one per shard.
pub fn producers(name: &str, task: &Task) -> Vec<String> {
    match task.shards {
        1 => vec![format!("task:{name}")],
        n => (0..n).map(|s| format!("task:{name}:{s}")).collect(),
    }
}

/// The streaming tasks as readers of the log (`pins`): the segments a task's shard still has to read stay (tasks skip runs
/// with nothing new, so one with nothing new holds nothing back).
pub fn readers() -> crate::pins::Pin {
    crate::pins::Pin { name: "tasks", held: |_| Box::pin(async { Ok(None) }), lapse: None, sweep: None, floor: Some(|l, f| Box::pin(floor(l, f))) }
}

async fn floor(lake: &Lake, mut floor: u64) -> Result<u64> {
    for (name, task) in STREAMS.all(&lake.cat).await? {
        for producer in producers(&name, &task) {
            let done = lake.cat.get(&producer_key(&producer)).await?.unwrap_or(0);
            floor = crate::pins::behind(lake, done, floor, |s| s.rows_of(&task.source) > 0).await?;
        }
    }
    Ok(floor)
}

/// What a lake keeps for its streaming tasks (invariant 301): the shards of them this node has run, for `/stats`.
#[derive(Default)]
pub struct Kept {
    pub(crate) shard_runs: std::sync::atomic::AtomicU64,
    turns: crate::jobs::Turns<Option<crate::clock::Instant>>, // (by shard's producer: its turn here and when its backoff ends; 12-09 audit M2)
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "tasks";
    const ABOUT: &'static str = "how many shards of its streaming tasks this node has run, for /stats, and each shard's turn and backoff";
    fn make() -> Self {
        Kept::default()
    }
}

/// Whether a streaming task named `name` has read every row of its source up to `at` (the log's end a RENAME of the source
/// takes), for each shard: no log segment from its mark (or the source's making, `begins`, as `tail` starts) up to `at` holds
/// rows of the source. Such a task's marks move to `at` when the source is renamed, and it reads the new name from there.
/// The rename holds the source's appends (`ddl::still`), so a task's next run reads the rest: this waits for it a moment (a
/// second at most), so a rename under a steady writer goes through, and says false only for a task that runs no sooner.
pub(crate) async fn caught_up(lake: &Lake, name: &str, task: &Task, at: u64) -> Result<bool> {
    let begins = lake.cat.meta(&table_key(&task.source)).await?.map_or(0, |m| m.begins());
    let mut tries = 0;
    loop {
        let mut behind = false;
        for producer in producers(name, task) {
            let done: u64 = lake.cat.get(&producer_key(&producer)).await?.unwrap_or(0);
            behind |= crate::pins::behind(lake, done.max(begins), at, |s| s.rows_of(&task.source) > 0).await? != at;
        }
        if !behind || tries == 40 {
            return Ok(!behind);
        }
        tries += 1;
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// A shard's run ended with `out`: its failure noted (logged when new, `job_failed`), its next turn after its backoff.
fn ended(app: &crate::app::App, mut turn: crate::jobs::Turn<Option<crate::clock::Instant>>, out: &Result<()>) {
    let what = format!("streaming task {}", turn.job());
    if out.is_err() {
        app.lake.node.metrics.job_failed("tasks");
    }
    turn.end(|x| {
        x.failed.note(&what, out.as_ref().err().map(|e| format!("{e:#}")));
        x.own = (x.failed.failures > 0).then(|| crate::clock::now() + x.failed.backoff());
    });
}

#[cfg(test)]
impl Kept {
    /// A shard's producer's turn here: its failures in a row, and whether its backoff is set.
    pub(crate) fn turn_of(&self, producer: &str) -> Option<(u32, bool)> { self.turns.with(producer, |x| (x.failed.failures, x.own.is_some())) }
}

/// A shard's turn that failed before it had rows to append (its progress unread, its query's error): its row in the run log
/// says why, and its backoff is its own (`ended`).
fn failed(app: &crate::app::App, turn: crate::jobs::Turn<Option<crate::clock::Instant>>, how: crate::runs::Started, task: &str, producer: &str, began: u64, e: anyhow::Error) {
    let out: Result<crate::runs::Did> = Err(e);
    crate::runs::ran(app, how, task, producer, began, 0, &out, None);
    ended(app, turn, &out.map(|_| ()));
}

/// Run this node's shards of every task over whatever arrived since each shard's last run. Each shard takes its own turn, with
/// its own backoff: one that fails waits alone (12-09 audit M2), its progress unreadable too (12-12 audit L3), so the job's
/// own backoff holds no other task.
pub async fn run_all(app: &crate::app::App) -> Result<()> {
    let (lake, members, log) = (&*app.lake, &*app.members, app.log()?);
    let hwm = lake.visible(); // not the watch: what this node's reads actually include
    let kept = lake.state::<Kept>()?;
    let now = crate::clock::now();
    let all = STREAMS.all(&lake.cat).await?;
    kept.turns.retain(|p| all.iter().any(|(name, task)| producers(name, task).iter().any(|q| q == p))); // (a dropped task's go)
    let mut runs = vec![];
    let started = || crate::runs::Started { by: Some(format!("commit {hwm}")), ..crate::runs::Started::of("stream_task") };
    let take_turn = |producer: &str| kept.turns.take(producer, producer, std::mem::take, |x| x.own.is_none_or(|t| t <= now)); // (None: running, or backing off)
    for (name, task) in &all {
        let shards = crate::place::Shards::here(members, &format!("task:{name}"), task.shards as usize);
        for (s, producer) in producers(name, task).into_iter().enumerate() {
            if !shards.runs(s as u32) {
                continue; // (another node's shard: its progress is that node's to read)
            }
            // (a shard whose progress can't be read fails its own turn, its row in the run log saying why, and backs off alone;
            // the others' runs still go)
            let done: u64 = match lake.cat.get(&producer_key(&producer)).await {
                Ok(done) => done.unwrap_or(0),
                Err(e) => {
                    if let Some(turn) = take_turn(&producer) {
                        let e = e.context(format!("streaming task {producer}'s progress"));
                        failed(app, turn, started(), name, &producer, crate::log::now_ms(), e);
                    }
                    continue;
                }
            };
            if hwm <= done {
                continue;
            }
            let Some(turn) = take_turn(&producer) else { continue };
            let (began, how) = (crate::log::now_ms(), started());
            // (a panic in one shard's run is that shard's failure, its row in the run log saying so, as an error's is: the
            // other shards' runs still go, and the kind backs off no task for it: 12-11 audit L1, as `jobs::run_of`). Boxed:
            // every commit wakes `run_all`, and only a task with commits it has not read gets here.
            let read: Result<Option<(std::sync::Arc<TableMeta>, RecordBatch, usize)>> = own(Box::pin(async {
                let rows = crate::jobs::added(lake, &crate::jobs::Input::commits(&task.source, done, hwm)).await?;
                if rows.iter().all(|b| b.num_rows() == 0) {
                    return Ok(None); // nothing new for this task: no run, no commit
                }
                // (read once, before its query runs: its columns for the rows, its rules for their checks, and its id, which its
                // commit names, so a RENAME of the target and a CREATE under its name while the query runs don't take the rows:
                // 12-10 audit M2)
                let meta = lake.table_meta(&task.target).await?;
                let (rows, peak) = crate::query::peaked(&lake.rt.memory_pool, run(lake, task, s as u32, rows)).await; // (its row's peak_memory, J9)
                let batch = target_rows(&meta, task, &rows?)?;
                Ok(Some((meta, batch, peak)))
            }))
            .await;
            let (meta, batch, peak) = match read {
                Ok(Some(read)) => read,
                Ok(None) => continue, // (its turn ends as it drops, with nothing noted)
                Err(e) => {
                    failed(app, turn, how, name, &producer, began, e);
                    continue;
                }
            };
            kept.shard_runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let src = Src { producer, seq: hwm, prev: Some(done), door: false, for_table: meta.marks.clone(), by: None }; // output + progress, if progress is still `done`, into the target it read
            let target = task.target.clone();
            let rows_out = batch.num_rows() as u64;
            runs.push(async move {
                // (its row in the run log as it ends: the rows it appended, or why it failed; a look with nothing new has none)
                let job = src.producer.clone();
                let (out, shaped_peak): (Result<crate::runs::Did>, _) = crate::query::peaked(&lake.rt.memory_pool, own(async {
                    let shaped = shape(lake, &meta, &target, batch, &src.producer).await?;
                    let ack = log.queue_shaped(target, src, shaped).await?.await?;
                    Ok(crate::runs::Did::of(&ack, rows_out))
                }))
                .await;
                crate::runs::ran(app, how, &name, &job, began, peak.max(shaped_peak), &out, None);
                let out = out.map(|_| ()); // (output, its checks' findings and progress in one commit; a run whose rows a check refuses fails alone, as before)
                ended(app, turn, &out);
                out
            });
        }
    }
    futures::future::join_all(runs).await; // (each shard's error is its own: noted by `ended`)
    Ok(())
}

/// `run`'s outcome, a panic in it an error of its own (`spawns::caught`), so one shard's panic fails that shard alone.
async fn own<T>(run: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    crate::spawns::caught(run).await.unwrap_or_else(|p| Err(anyhow::anyhow!("a streaming task's run panicked: {p}")))
}

/// One shard's output for new source rows.
async fn run(lake: &Lake, task: &Task, shard: u32, mut rows: Vec<RecordBatch>) -> Result<RecordBatch> {
    if task.shards > 1 {
        let col = task.shard_by.as_deref().context("shard_by is required with shards > 1")?;
        rows = rows.iter().map(|b| shard_rows(b, col, shard, task.shards)).collect::<Result<_>>()?;
    }
    over(lake, &task.source, rows, &task.sql).await
}

/// A run's rows as its target's: by position, in SQL's order (`TableMeta::sql_columns`), then in the order the target's
/// columns are stored, which the log keeps.
fn target_rows(meta: &TableMeta, task: &Task, rows: &RecordBatch) -> Result<RecordBatch> {
    if let Some(names) = &task.columns {
        // (the columns it filled before the target's moved, written out: by name, the rest NULL)
        let types: std::collections::HashMap<String, String> = meta.sql_columns().into_iter().collect();
        let filled = names.iter().map(|c| Ok((c.clone(), types.get(c).with_context(|| format!("{} has no column {c}", task.target))?.clone()))).collect::<Result<Vec<_>>>()?;
        let batch = crate::query::cast_as(rows, &schema(&filled)?)?;
        return crate::rules::fit::conform(&batch, &schema(&meta.logical_columns())?);
    }
    let batch = crate::query::cast_as(rows, &schema(&meta.sql_columns())?)?;
    match meta.moved() {
        false => Ok(batch),
        true => crate::rules::fit::conform(&batch, &schema(&meta.logical_columns())?), // (by name)
    }
}

/// A run's rows shaped for its target as a loading door's are (`rules::shape`, `How::Load`: a keyed target's rows are upserts,
/// as a door's), with the rows its EXPECT and DROP ROW checks' findings make (`views::table_checked`), which commit with them:
/// a pipeline's rows meet the same rules as every door's (step 9).
async fn shape(lake: &Lake, meta: &std::sync::Arc<TableMeta>, target: &str, batch: RecordBatch, producer: &str) -> Result<crate::rules::Shaped> {
    let rows = crate::rules::Rows::Named(batch, crate::rules::LeftOut::None); // (the target's columns already: `target_rows`)
    let shaped = crate::rules::shape(&meta.rules()?, target, rows, crate::rules::How::Load, &crate::defaults::Node::of_node(lake)).await?; // (a streaming task is the node's own work)
    let found = crate::views::table_checked(meta, target, producer, shaped.expected())?;
    Ok(shaped.with_derived(found))
}

/// Register a task (leader only): its SQL must plan, and the target table is created from the
/// query's output columns if it doesn't exist yet.
pub async fn create(lake: &Lake, name: &str, task: &Task, scope: &crate::rights::Scope) -> Result<()> {
    if task.shards > 1 && task.shard_by.is_none() {
        bail!("shard_by is required with shards > 1");
    }
    if let Some(m) = lake.cat.get::<TableMeta>(&table_key(&task.source)).await? {
        if let Some(f) = m.kept_by() {
            return Err(TableMeta::kept_elsewhere(&task.source, f, "a task over it reads Pondra's log, which doesn't hold its rows"));
        }
    }
    let ctx = session_for(lake, &task.sql, "", None, scope).await?;
    let df = crate::engine::sql(&ctx, &crate::sys::planned(&task.sql)?).await?;
    let out = crate::query::run_schema(&ctx, df.logical_plan())?.as_arrow().clone(); // (the types as the query runs, not as the planner first typed them: the table takes them)
    let task = &Task { made: Some(lake.visible()), ..task.clone() }; // (on the leader: past a DROP of a task of its name)
    let mut puts = vec![(task_key(name), json(task))];
    if lake.cat.get::<TableMeta>(&table_key(&task.target)).await?.is_none() {
        let columns = out.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
        puts.push((table_key(&task.target), json(&{ let mut entry = TableMeta::with_columns(columns); entry.key = task.key.clone(); entry.publish = default_publish(); entry })));
    }
    lake.cat.commit(puts, &[]).await
}

/// Whether a streaming task of this name is there (`DROP TASK` drops one of either kind).
pub async fn exists(lake: &Lake, name: &str) -> Result<bool> { Ok(lake.cat.get::<Task>(&task_key(name)).await?.is_some()) }

/// `DROP TASK` of a streaming task (leader, under the lake's lock): its entry and its shards'
/// progress go in one commit, so `run_all` finds no task and runs nothing more. A run already
/// computed commits what it read, or is refused once the progress it read is gone (compare-and-swap).
pub async fn drop_task(lake: &Lake, name: &str) -> Result<()> {
    let Some(task) = lake.cat.get::<Task>(&task_key(name)).await? else { return Ok(()) };
    let gone: Vec<String> = std::iter::once(task_key(name)).chain(producers(name, &task).iter().map(|p| producer_key(p))).collect();
    lake.cat.commit(vec![], &gone).await?;
    crate::log::forget_producers(lake, producers(name, &task)); // (the sequencer's memory of their marks goes with them)
    Ok(())
}

/// The rows whose `col` hashes to `shard` (fixed seed: every node agrees).
fn shard_rows(b: &RecordBatch, col: &str, shard: u32, shards: u32) -> Result<RecordBatch> {
    let Some(array) = b.column_by_name(col) else { bail!("no column {col}") };
    let mut hashes = vec![0u64; b.num_rows()];
    create_hashes([array], &RandomState::with_seed(42), &mut hashes)?;
    let keep: BooleanArray = hashes.iter().map(|h| Some(h % shards as u64 == shard as u64)).collect();
    Ok(filter_record_batch(b, &keep)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_renamed_moves_its_source_target_and_sql_and_keeps_the_rest() {
        let t = Task {
            source: "ev".into(), target: "ev_out".into(), sql: "SELECT * FROM ev".into(), key: vec!["id".into()], shards: 2,
            shard_by: Some("id".into()), columns: Some(vec!["id".into(), "n".into()]), made: Some(7),
        };
        let names = |n: &str| match n { "ev" => "ev2".to_string(), "ev_out" => "ev_out2".to_string(), other => other.to_string() };
        let r = t.tables_renamed(&|s| Some(s.replace("FROM ev", "FROM ev2")), &names).expect("renamed");
        assert_eq!((r.source.as_str(), r.target.as_str(), r.sql.as_str()), ("ev2", "ev_out2", "SELECT * FROM ev2"));
        assert!(r.key == t.key && r.shards == 2 && r.shard_by == t.shard_by && r.columns == t.columns && r.made == Some(7), "the commit it was made after too");
        assert!(t.tables_renamed(&|_| None, &names).is_none(), "a sql that can't be edited refuses the task");
        assert_eq!(t.source, "ev", "the task it came from is not changed");
    }

    #[tokio::test]
    async fn a_shards_panic_is_its_own_error() {
        let e = own::<u8>(async { panic!("boom") }).await.expect_err("a panic is an error");
        assert!(e.to_string().contains("panicked") && e.to_string().contains("boom"), "{e}");
        assert_eq!(own(async { Ok(7) }).await.unwrap(), 7);
        let e = own::<u8>(async { anyhow::bail!("no rows") }).await.expect_err("an error stays one");
        assert_eq!(e.to_string(), "no rows");
    }
}
