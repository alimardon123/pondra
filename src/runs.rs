//! What procedures did, and what runs on a schedule (ADR-027).
//!
//! - **The run log** (`pondra.runs`): a row per run (a procedure call, a task's tick, a view's filling) — its routine,
//!   caller, node, job, arguments, start and end, status, notices and error, and since step 11 its kind (`call`, `task`,
//!   `view.fill`), what started it, its try and the run of its graph it is part of (P6's room: step, place, why,
//!   peak_memory) — in a keyed table of the lake's own
//!   (`pondra$runs`, hidden), so every node's calls are there, and outlive the nodes. A call's row
//!   is written as it starts (`running`) and again as it ends, by a writer on each node that sends
//!   them in batches: a call never waits for its log. Rows go after `PONDRA_RUNS_DAYS` (30).
//! - **A job kind's run** (a view kept by key, a stream join, an emission, a streaming task's shard) is a row too, written as
//!   it ends, when it committed something or failed (`ran`): its `kind` is the kind (`view.rerun`, `stream_task`, …), its job
//!   its producer. Its ok runs that a commit started fold into one row per job per minute (`Fold`); a run that found nothing
//!   to do writes none.
//! - **Tasks**: `CREATE TASK nightly SCHEDULE 'cron 0 2 * * * UTC' AS CALL report(current_date -
//!   1)`, or `SCHEDULE '5 minutes'`. The leader runs each tick once: it commits the tick it is
//!   about to run (`jt/`), then runs it with the job `task:{name}:{tick}`, then marks it done. A
//!   new leader finding a tick claimed but not done runs it again with the same job, so its writes
//!   land once; ticks missed while no node led are run once, as the latest of them.
//! - **Task graphs** (ADR-045): `CREATE TASK load AFTER nightly WHEN … WITH (retries = 2) AS …`. A
//!   task with `AFTER` has no schedule: it runs once every task it follows has ended well in the
//!   same run of their graph (the first task's tick, which its tick is too), claimed and marked done
//!   as a scheduled one is. `WHEN` false is a run `skipped`, which counts as done; `RETURN`'s value
//!   is the run's result (`pondra.result('load')`); `EXECUTE TASK nightly (day => …)` claims a tick
//!   now: `EXECUTE TASK` runs the task it names, suspended or not, and the tasks after it that aren't
//!   suspended; a suspended task's followers wait. A run's values are worked out once,
//!   when its tick is claimed: what `EXECUTE TASK` gave, and the first task's `DECLARE PARAMETER`
//!   defaults for the rest, so every task in the run sees the same `$day`. A suspended task takes
//!   no tick of its own, and in a scheduled run neither does what follows it.
//! - **`pondra.routines`, `pondra.tasks`**: the catalog's functions, procedures and tasks, as
//!   tables (`SHOW FUNCTIONS`, `SHOW PROCEDURES`, `SHOW TASKS` read them).
use crate::auth::Role;
use crate::answer::Answer;
use crate::routines::Who;
use crate::expander::{Kind, Routine};
use crate::app::App;
use crate::store::{json, table_key, Lake, TableMeta};
use crate::records::Of;
use anyhow::{bail, ensure, Context, Result};
use chrono::{Datelike, TimeZone, Timelike};
use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::sql::sqlparser::{keywords::Keyword, parser::Parser, tokenizer::Token};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

pub const TABLE: &str = "pondra$runs";

fn now_ms() -> u64 { crate::log::now_ms() }

pub fn new_id() -> String { uuid::Uuid::new_v4().simple().to_string() }

/// The run log's columns (a keyed table: a run's newest row is its row). Stored columns only grow, at the end (past
/// `_deleted`): a run log made before keeps its rows and gets the new ones once (`create_log`).
pub(crate) fn columns() -> Vec<(String, String)> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    let ts = crate::answer::type_name(&DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    let text = |n: &str| (n.to_string(), "Utf8".to_string());
    let int = |n: &str| (n.to_string(), "Int64".to_string());
    vec![text("id"), text("routine"), text("caller"), text("node"), text("job"), text("args"), ("started".into(), ts.clone()), ("ended".into(), ts), text("status"), text("notices"), text("error"), ("_deleted".into(), "Boolean".into()),
         text("kind"), text("step"), int("attempt"), text("parent"), text("started_by"), text("place"), text("why"), int("peak_memory")]
}

/// Leader: the run log's table, made the first time a node has a line for it, or given the columns this build adds to one
/// made before (`Ddl::RunLog`).
pub async fn create_log(lake: &Lake) -> Result<serde_json::Value> {
    match lake.cat.get::<TableMeta>(&table_key(TABLE)).await? {
        None => {
            let days: u64 = crate::env::value("PONDRA_RUNS_DAYS");
            let meta = { let mut entry = TableMeta::with_columns(columns()); entry.key = vec!["id".into()]; entry.ttl = Some(("started".into(), days * 86400)); entry.tiered = lake.visible(); entry.ids = true; entry };
            lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
        }
        Some(mut meta) => {
            if crate::history::grown(&mut meta, &columns()) {
                lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
            }
        }
    }
    Ok(serde_json::json!({"table": "pondra.runs"}))
}

tokio::task_local! {
    /// Who a call is made for, as the run log says it, when not a token's role: `task:nightly`.
    pub static CALLER: String;
}

/// One call, as the run log has it.
#[derive(Clone)]
struct Line {
    id: String,
    routine: String,
    caller: String,
    node: String,
    job: Option<String>,
    args: String,
    started: u64,
    ended: Option<u64>,
    status: &'static str,
    notices: Option<String>,
    error: Option<String>,
    kind: Option<String>,
    started_by: Option<String>,
    attempt: Option<u32>,
    parent: Option<String>,
    why: Option<String>,
    peak_memory: Option<i64>,
}

/// What a run is, beside its routine and caller (the run log's columns since step 11 J4): its `kind` (`call`: a procedure,
/// a DO block or a file's run; `task`: a task's tick; `view.fill`: a view's filling), what started it (`by`: `asked`,
/// `tick {ms}`, `after {run ids}`, `commit {n}`), its try (`attempt`, from 1: a task's retries) and the run of its graph
/// it is part of (`parent`: the first task's run), why a view run went its way (`why`, G1d: its pick) and a job kind's
/// run's peak memory (`peak_memory`, J9: `ran`). P6's room: `step` and `place` are written empty until pipelines and
/// places (C1) fill them.
#[derive(Clone)]
pub(crate) struct Started {
    pub(crate) kind: &'static str,
    pub(crate) by: Option<String>,
    pub(crate) attempt: Option<u32>,
    pub(crate) parent: Option<String>,
}

impl Started {
    /// A run of `kind`, nothing more said of it.
    pub(crate) fn of(kind: &'static str) -> Started {
        Started { kind, by: None, attempt: None, parent: None }
    }
}

/// What a job kind's run did (`ran`, `recorded`): `Nothing`, which found nothing to do and committed nothing (no row); `Ran`,
/// which committed (its rows not counted); `Wrote(n)`, which committed n rows.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Did {
    Nothing,
    Ran,
    Wrote(u64),
}

impl Did {
    /// What an append's ack says it did: `rows` rows, unless the lake refused them or another run committed first (Nothing).
    pub(crate) fn of(ack: &crate::log::Ack, rows: u64) -> Did {
        if ack.conflict || ack.duplicate || ack.gone || ack.refused { Did::Nothing } else { Did::Wrote(rows) }
    }

    fn rows(self) -> Option<u64> {
        match self {
            Did::Wrote(n) => Some(n),
            _ => None,
        }
    }
}

/// The row of a job kind's run (a view's, a streaming task's shard's) that began at `began` (`now_ms`) and ended as `out`
/// says: `ok` with what it did, or `failed` with its error; none for one that found nothing to do, so a kind looked at every
/// 500 ms writes no row for a look with nothing in it. A failure is written as it ends; an ok run that a commit started folds
/// into its job's row for the minute (`Fold`). `routine`: the object it ran for; `job`: its producer; `peak`: the most its
/// statements held at once, in bytes (`query::peaked`), a fold's the most of its runs'.
pub(crate) fn ran(app: &App, how: Started, routine: &str, job: &str, began: u64, peak: usize, out: &Result<Did>, why: Option<&str>) {
    let foldable = how.by.as_deref().is_some_and(|by| by.starts_with("commit "));
    let mut line = Line::new(app, routine, how.kind.to_string(), Some(job), "{}".into(), None, how);
    (line.started, line.ended, line.peak_memory) = (began, Some(now_ms()), Some(peak as i64));
    line.why = why.map(String::from);
    match out {
        Ok(Did::Nothing) => {}
        Ok(did) => {
            line.status = "ok";
            match foldable {
                true => send(app, (line, None, Some(*did))),
                false => {
                    line.notices = said(1, did.rows()).map(cut);
                    log(app, line, None);
                }
            }
        }
        Err(e) => {
            line.status = "failed";
            line.error = Some(cut(format!("{e:#}")));
            log(app, line, None);
        }
    }
}

/// A job kind's run (`ran`) as `run` ends, its row written as it ends with its statements' peak (`query::peaked`); how it
/// went stays its caller's.
pub(crate) async fn recorded(app: &App, how: Started, routine: &str, job: &str, run: impl std::future::Future<Output = Result<Did>>) -> Result<()> {
    recorded_why(app, how, routine, job, async { (run.await, None) }).await
}

/// `recorded`, for a kind whose run says why it went its way (view.rerun: `rerun::to_run`'s pick), written as its row's `why`:
/// a failed run's too, where it failed after its pick (12-11 audit L5).
pub(crate) async fn recorded_why(app: &App, how: Started, routine: &str, job: &str, run: impl std::future::Future<Output = (Result<Did>, Option<String>)>) -> Result<()> {
    let began = now_ms();
    let ((out, why), peak) = crate::query::peaked(&app.lake.rt.memory_pool, run).await;
    ran(app, how, routine, job, began, peak, &out, why.as_deref());
    out.map(|_| ())
}

impl Line {
    /// A run's line as it starts (`running`), on this node: `id` given, or a new one.
    fn new(app: &App, routine: &str, caller: String, job: Option<&str>, args: String, id: Option<String>, how: Started) -> Line {
        Line { id: id.unwrap_or_else(new_id), routine: routine.into(), caller, node: app.members.me().to_string(), job: job.map(String::from),
               args: cut(args), started: now_ms(), ended: None, status: "running", notices: None, error: None,
               kind: Some(how.kind.to_string()), started_by: how.by, attempt: how.attempt, parent: how.parent, why: None, peak_memory: None }
    }
}

/// A call being logged: its line, written as it starts and again as it ends; one dropped before it
/// ended (its caller went, its task's time ran out) ends as `stopped`, never `running` for good.
pub struct Run(Option<(App, Line)>, #[allow(dead_code)] crate::node_state::Use); // (a run is a use of its node: `idle.rs`)

impl Drop for Run {
    fn drop(&mut self) {
        if let Some((app, mut line)) = self.0.take() {
            (line.ended, line.status) = (Some(now_ms()), "stopped");
            line.error = Some("it stopped before it ended: its caller went, or its time ran out".into());
            log(&app, line, None);
        }
    }
}

impl Run {
    pub fn start(app: &App, routine: &str, role: Role, job: Option<&str>, args: &RecordBatch, id: Option<String>) -> Run {
        Run::begin(app, routine, role, job, args_text(args), id)
    }

    /// A call whose arguments are said as they are: a DO block's `{"language": …, "code": …}`.
    pub fn begin(app: &App, routine: &str, role: Role, job: Option<&str>, args: String, id: Option<String>) -> Run {
        let caller = CALLER.try_with(|c| c.clone()).unwrap_or_else(|_| format!("{role:?}").to_lowercase());
        Run::open(app, Line::new(app, routine, caller, job, args, id, Started { by: Some("asked".into()), ..Started::of("call") }))
    }

    /// A run's line, logged as it starts: a use of its node until it ends (`idle.rs`).
    fn open(app: &App, line: Line) -> Run {
        log(app, line.clone(), None);
        Run(Some((app.clone(), line)), app.lake.node.idle.begin())
    }

    /// Its try, from 1 (a task's retries): its row says the last.
    fn tried(&mut self, attempt: u32) {
        if let Some((_, line)) = &mut self.0 {
            line.attempt = Some(attempt)
        }
    }

    /// The call's line, ended; the answer says when it is in the log (a task waits for it before
    /// its tick is done, so a tick that wrote is never missing from the log).
    pub fn end(self, app: &App, out: &Result<Answer>, notices: Vec<String>) -> tokio::sync::oneshot::Receiver<()> {
        self.ended(app, if out.is_ok() { "ok" } else { "failed" }, out.as_ref().err().map(|e| format!("{e:#}")), notices)
    }

    /// A run of the node's own work, not a call: a view's filling (`views::fill_all`). `caller` says which work
    /// (`fill`), `of` is its routine (the view), `job` its producer, `args` what it runs over, `how` its kind and what
    /// started it.
    pub(crate) fn job(app: &App, caller: &str, of: &str, job: &str, args: serde_json::Value, how: Started) -> Run {
        Run::open(app, Line::new(app, of, caller.to_string(), Some(job), args.to_string(), None, how))
    }

    /// A run's line, ended as `out` says: `ok` with its notices (what it did), or `failed` with its error.
    pub fn finish(self, app: &App, out: Result<Vec<String>>) {
        let _ = match out {
            Ok(notices) => self.ended(app, "ok", None, notices),
            Err(e) => self.ended(app, "failed", Some(format!("{e:#}")), vec![]),
        };
    }

    /// The call's line, ended as `status` says (a task's run may be `skipped`).
    pub(crate) fn ended(mut self, app: &App, status: &'static str, error: Option<String>, notices: Vec<String>) -> tokio::sync::oneshot::Receiver<()> {
        let (_, mut line) = self.0.take().expect("a run ends once");
        (line.ended, line.status) = (Some(now_ms()), status);
        line.error = error.map(cut);
        line.notices = (!notices.is_empty()).then(|| cut(notices.join("\n")));
        let (done, written) = tokio::sync::oneshot::channel();
        log(app, line, Some(done));
        written
    }
}

/// At most 64 KB of it (the rest is in the node's log).
fn cut(mut s: String) -> String {
    if s.len() > 65536 {
        let mut at = 65536;
        while !s.is_char_boundary(at) {
            at -= 1;
        }
        s.truncate(at);
        s.push('…');
    }
    s
}

/// The arguments as JSON: `{"day": "2026-09-27", "to": ["ann@example.com"]}`.
fn args_text(args: &RecordBatch) -> String {
    if args.num_columns() == 0 {
        return "{}".into();
    }
    crate::answer::json_each(args).map(|rows| String::from_utf8_lossy(&rows.join(&b',')).into_owned()).unwrap_or_default()
}

/// A line for the writer, its `done` told when it is in the log, and (a job kind's ok run that a commit started) the run's
/// `Did`, which folds it into its job's row for the minute (`Fold`).
type Sent = (Line, Option<tokio::sync::oneshot::Sender<()>>, Option<Did>);

/// What a lake keeps for its runs (invariant 301): its run log's writer, made on the first line, and its tasks as of the
/// catalog's version they were read at (`tasks`).
#[derive(Default)]
pub struct Kept {
    writer: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<Sent>>,
    tasks: crate::lake_state::ByVersion<Arc<Vec<(String, Task)>>>,
    ticking: crate::jobs::Turns<()>, // (by task, `task:{name}`: a tick running on this leader; a dropped task's goes at a look after its tick, `ticks`)
    before: std::sync::OnceLock<(std::sync::Weak<crate::store::Lake>, Duration)>, // (the lake of the node this one started beside, and how long that one goes on at most: `beside`)
}

/// `lake`'s node starts beside the node whose lake is `old`, at its address, which goes on running what it has begun for at
/// most `most` (ADR-077 part 2): `mark_stopped` waits for that one's end.
#[cfg(feature = "doors")]
pub(crate) fn beside(lake: &crate::store::Lake, old: std::sync::Weak<crate::store::Lake>, most: Duration) {
    if let Ok(kept) = lake.state::<Kept>() {
        let _ = kept.before.set((old, most));
    }
}

/// A task's result as its record keeps it: the SQL the next task's text is given (`results`), e.g. `arrow_cast('6', 'Int64')`.
/// The column shows the value itself: `6`, a text unquoted (its doubled quotes made one), NULL as NULL. Anything else as it is.
fn shown_result(sql: &str) -> Option<String> {
    let Some(inner) = sql.strip_prefix("arrow_cast(").and_then(|s| s.strip_suffix(')')) else { return Some(sql.to_string()) };
    let Some((value, _)) = inner.rsplit_once(", '").filter(|(_, ty)| ty.ends_with('\'')) else { return Some(sql.to_string()) }; // (the type it is cast to is not shown)
    match value {
        "NULL" => None,
        v if v.len() >= 2 && v.starts_with('\'') && v.ends_with('\'') => Some(v[1..v.len() - 1].replace("''", "'")),
        v => Some(v.to_string()),
    }
}

#[cfg(test)]
impl Kept {
    pub(crate) fn ticking(&self) -> &crate::jobs::Turns<()> { &self.ticking }
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "runs";
    const ABOUT: &'static str = "its run log's writer, its tasks as of the catalog's version they were read at, and each task's tick running on this leader";
    fn make() -> Self {
        Kept::default()
    }
}

fn log(app: &App, line: Line, done: Option<tokio::sync::oneshot::Sender<()>>) {
    send(app, (line, done, None));
}

fn send(app: &App, sent: Sent) {
    if app.log.is_none() || !app.members.keeps_records() {
        return; // (a read-only node writes nothing; a joined page's node keeps the records)
    }
    let Ok(kept) = app.lake.state::<Kept>() else { return };
    let tx = kept.writer.get_or_init(|| {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        crate::history::keep(&app.lake, write(app.clone(), rx));
        tx
    });
    let _ = tx.send(sent);
}

/// What the rows of job runs say (`ran`, `Fold`): one run's rows, or a fold's runs and rows (none for a run that wrote nothing).
fn said(runs: u64, rows: Option<u64>) -> Option<String> {
    match (runs, rows) {
        (1, Some(n)) => Some(format!("{n} rows written")),
        (1, None) => None,
        (r, Some(n)) => Some(format!("{r} runs, {n} rows written")),
        (r, None) => Some(format!("{r} runs")),
    }
}

/// A job's ok runs that a commit started, of one UTC minute (of their `ended`): one row for them, written when the minute is
/// over (`fold_due`), so a job's commits at commit rate are a row a minute. `line` is the first run's (its id, start and kind),
/// `ended` the last run's; `last_by` the last run's `started_by`.
struct Fold {
    line: Line,
    runs: u64,
    rows: Option<u64>,
    last_by: Option<String>,
}

impl Fold {
    fn new(line: Line, did: Did) -> Fold {
        Fold { runs: 1, rows: did.rows(), last_by: line.started_by.clone(), line }
    }

    fn add(&mut self, line: Line, did: Did) {
        self.runs += 1;
        self.rows = match (self.rows, did.rows()) {
            (None, None) => None,
            (a, b) => Some(a.unwrap_or(0) + b.unwrap_or(0)),
        };
        (self.line.ended, self.line.peak_memory) = (self.line.ended.max(line.ended), self.line.peak_memory.max(line.peak_memory));
        self.last_by = line.started_by;
        if line.why.is_some() { self.line.why = line.why; } // (a folded minute keeps its last run's why)
    }

    /// The fold's row: `ok`, its notices, and (for more than one run) the commits it was over, `commits {first}..{last}`.
    fn close(self) -> Line {
        let Fold { mut line, runs, rows, last_by } = self;
        if runs > 1 {
            let number = |by: &str| by.trim_start_matches("commit ").to_string();
            let first = line.started_by.as_deref().map(number).unwrap_or_default();
            let last = last_by.as_deref().map(number).unwrap_or_else(|| first.clone());
            line.started_by = Some(format!("commits {first}..{last}"));
        }
        line.notices = said(runs, rows).map(cut);
        line
    }
}

/// When a fold may close: the end of the minute its runs ended in, and a second more (a run just in is still counted).
fn fold_due(fold: &Fold) -> u64 { (fold.line.ended.unwrap_or(0) / 60_000 + 1) * 60_000 + 1000 }

/// The folds `now` has passed, closed (each once, removed from `folds`): their rows, to be written.
fn close(folds: &mut HashMap<String, Fold>, now: u64) -> Vec<Line> {
    let past: Vec<String> = folds.iter().filter(|(_, f)| fold_due(f) <= now).map(|(job, _)| job.clone()).collect();
    past.iter().filter_map(|job| folds.remove(job)).map(Fold::close).collect()
}

/// Takes a line the writer was sent: an ok run a commit started joins its job's open fold (one of another minute closes first,
/// into `lines`); any other line is a row of its own, as the writer has always taken them.
fn take(folds: &mut HashMap<String, Fold>, lines: &mut Vec<Line>, dones: &mut Vec<Option<tokio::sync::oneshot::Sender<()>>>, (line, done, did): Sent) {
    let Some(did) = did else {
        lines.retain(|x: &Line| x.id != line.id);
        lines.push(line);
        dones.push(done);
        return;
    };
    let minute = |l: &Line| l.ended.unwrap_or(0) / 60_000;
    let key = line.job.clone().unwrap_or_default();
    if folds.get(&key).is_some_and(|f| minute(&f.line) != minute(&line)) {
        if let Some(f) = folds.remove(&key) {
            lines.push(f.close());
        }
    }
    match folds.get_mut(&key) {
        Some(f) => f.add(line, did),
        None => {
            folds.insert(key, Fold::new(line, did));
        }
    }
}

/// This node's lines are in the log (`wait` looks again).
static WRITTEN: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Wait for run `id` to end (`AWAIT 'id'`, the id `pondra.start` gave): its error if it failed, or
/// if its node stopped under it. Looked for again as this node writes its lines, and every second
/// for another node's; a run not in the log after 10 s is no run.
pub async fn wait(app: &App, id: &str, scope: &crate::rights::Scope) -> Result<()> {
    let sql = format!("SELECT status, error FROM pondra.runs WHERE id = '{}'", id.replace('\'', "''"));
    let since = crate::clock::Instant::now();
    loop {
        let written = WRITTEN.notified(); // (woken by any write from here on)
        let rows = Box::pin(app.query(&sql, Some("0"), scope)).await?;
        if let Some(b) = rows.iter().find(|b| b.num_rows() > 0) {
            let text = |i: usize| -> Result<Option<String>> {
                let c = datafusion::arrow::compute::cast(b.column(i), &datafusion::arrow::datatypes::DataType::Utf8)?;
                let c = c.as_any().downcast_ref::<StringArray>().context("text")?;
                Ok(c.is_valid(0).then(|| c.value(0).to_string()))
            };
            match (text(0)?.unwrap_or_default().as_str(), text(1)?) {
                ("ok", _) => return Ok(()),
                ("running", _) => {}
                ("stopped", _) => bail!("run {id} stopped: its node stopped under it"),
                (status, error) => bail!("run {id} {status}: {}", error.unwrap_or_default()),
            }
        } else if since.elapsed() > Duration::from_secs(10) {
            bail!(crate::codes::coded("42704", format!("no run {id}: AWAIT takes a handle ($h = ASYNC …) or a run's id (pondra.start)")));
        }
        tokio::select! {
            _ = written => {}
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

/// This node's log writer: what came in a moment, one row per run (its newest), appended exactly
/// once (one producer, a seq per batch, retried as it was).
async fn write(app: App, mut rx: tokio::sync::mpsc::UnboundedReceiver<Sent>) {
    let producer = format!("runs-{}", new_id());
    let (mut seq, mut made) = (0, false);
    let mut folds: HashMap<String, Fold> = HashMap::new(); // (each job's ok runs of the minute they ended in: `take`)
    loop {
        // (the next line, or the time an open fold may close: no timer when none is open)
        let woke = match folds.values().map(fold_due).min() {
            None => crate::history::next(&app.lake, &mut rx).await.map(Some),
            Some(at) => tokio::select! {
                got = crate::history::next(&app.lake, &mut rx) => got.map(Some),
                _ = tokio::time::sleep(Duration::from_millis(at.saturating_sub(now_ms()))) => Some(None),
            },
        };
        let Some(woke) = woke else {
            // (the node is stopping, and every line sent before is taken: the open folds are written, then the writer ends)
            if !app.lake.cat.closed() {
                let lines = close(&mut folds, u64::MAX);
                if !lines.is_empty() {
                    flush(&app, &producer, &mut seq, &mut made, &lines, vec![]).await;
                }
            }
            return;
        };
        let (mut lines, mut dones) = (vec![], vec![]);
        if let Some(first) = woke {
            if !crate::history::ending(&app.lake) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            take(&mut folds, &mut lines, &mut dones, first);
            while let Ok(sent) = rx.try_recv() {
                take(&mut folds, &mut lines, &mut dones, sent);
            }
        }
        if app.lake.cat.closed() {
            folds.clear(); // (a node its own stop closed writes nothing more: its open folds' runs go with it, as a killed node's do)
        } else {
            lines.extend(close(&mut folds, now_ms())); // (closed folds ride this pass's batch; a pass with only folded lines writes nothing)
        }
        if !lines.is_empty() {
            flush(&app, &producer, &mut seq, &mut made, &lines, dones).await;
        }
    }
}

/// Appends `lines` as the writer's next batch, retried as it was (its seq), and tells the `dones` once they are in.
async fn flush(app: &App, producer: &str, seq: &mut u64, made: &mut bool, lines: &[Line], dones: Vec<Option<tokio::sync::oneshot::Sender<()>>>) {
    *seq += 1;
    for attempt in 0.. {
        match append(&crate::history::through(app), producer, *seq, lines, made).await {
            Ok(()) => {
                dones.into_iter().flatten().for_each(|d| { let _ = d.send(()); });
                WRITTEN.notify_waiters();
                break;
            }
            Err(e) if attempt >= 30 => {
                eprintln!("the run log lost {} rows: {e:#}", lines.len());
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

/// The run log's table as this build writes it, by the leader (`Ddl::RunLog`): made, when `make` (a line to write), or given
/// the columns this build adds. One already so, or none with nothing to write, is left as it is.
async fn current(app: &App, make: bool) -> Result<()> {
    let meta = app.lake.cat.get::<TableMeta>(&table_key(TABLE)).await?;
    if meta.map_or(make, |m| m.columns().len() < columns().len()) {
        crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::RunLog]), None, false, &crate::auth::Principal::node()).await?; // (the run log's table: the node's own)
    }
    Ok(())
}

async fn append(app: &App, producer: &str, seq: u64, lines: &[Line], made: &mut bool) -> Result<()> {
    if !*made {
        current(app, true).await?;
    }
    *made = true;
    let schema = crate::answer::schema(&columns())?;
    let text = |f: &dyn Fn(&Line) -> Option<String>| Arc::new(lines.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let int = |f: &dyn Fn(&Line) -> Option<i64>| Arc::new(lines.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    let time = |f: &dyn Fn(&Line) -> Option<u64>| Arc::new(lines.iter().map(|l| f(l).map(|ms| ms as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    let columns = vec![
        text(&|l| Some(l.id.clone())),
        text(&|l| Some(l.routine.clone())),
        text(&|l| Some(l.caller.clone())),
        text(&|l| Some(l.node.clone())),
        text(&|l| l.job.clone()),
        text(&|l| Some(l.args.clone())),
        time(&|l| Some(l.started)),
        time(&|l| l.ended),
        text(&|l| Some(l.status.to_string())),
        text(&|l| l.notices.clone()),
        text(&|l| l.error.clone()),
        Arc::new(datafusion::arrow::array::BooleanArray::from(vec![None; lines.len()])) as ArrayRef,
        text(&|l| l.kind.clone()),
        text(&|_| None), // step (P6), place (C1): room
        int(&|l| l.attempt.map(i64::from)),
        text(&|l| l.parent.clone()),
        text(&|l| l.started_by.clone()),
        text(&|_| None),
        text(&|l| l.why.clone()),
        int(&|l| l.peak_memory),
    ];
    let batch = RecordBatch::try_new(schema, columns)?;
    app.log()?.append(TABLE.into(), crate::log::Src { producer: producer.into(), seq, prev: None, door: false, for_table: None, by: None, keys: None }, batch).await?;
    Ok(())
}

/// Runs whose node stopped under them (killed, restarted, gone from the cluster) are marked
/// `stopped`, so none says `running` for good: each node marks its own address's from before it
/// started, once it serves; a leader, those of every node not in the cluster when it starts to lead,
/// then those of each node it sees leave, once it has been gone a minute. (So the log is read when a
/// node goes, not every 30 s: a month of a task every second is millions of rows. A run that ends
/// after all writes its row again: the newest row is its row.)
pub fn mark_stopped(app: App) {
    let node = app.lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move { // (the node's own work)
        let since = now_ms();
        if crate::backup::frozen(&app.lake) {
            return; // (a backup runs nothing, and writes no run log: ADR-070)
        }
        let own = async {
            // (a node beside this one still runs what it began, at this address: told apart by nothing a row says, its runs
            // were marked stopped as they ran, and whoever waited for one was told so)
            if let Some((old, most)) = app.lake.state::<Kept>().ok().and_then(|k| k.before.get().cloned()) {
                let from = crate::clock::Instant::now();
                while old.strong_count() > 0 && from.elapsed() < most {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
            if let Err(e) = stopped(&app, since, Some(app.members.me())).await {
                eprintln!("runs whose node stopped: {e:#}");
            }
        };
        futures::future::join(own, others_stopped(&app, since)).await;
    });
}

/// `mark_stopped`'s look at the other nodes' runs, which a leader keeps up.
async fn others_stopped(app: &App, since: u64) {
    // (`left`: nodes gone, and since when; each is asked about once it's been gone a minute, and
    // again while it has runs too new to tell from one just begun)
    let (mut led, mut seen, mut left) = (false, HashSet::new(), HashMap::<String, u64>::new());
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        if !app.members.is_leader() {
            (led, seen, left) = (false, HashSet::new(), HashMap::new());
            continue;
        }
        let live: HashSet<String> = app.members.nodes().into_iter().collect();
        for n in seen.difference(&live) {
            left.entry(n.clone()).or_insert_with(now_ms);
        }
        left.retain(|n, _| !live.contains(n));
        seen = live;
        let asked: Vec<Option<String>> = match led {
            false => vec![None],
            true => left.iter().filter(|(_, at)| now_ms().saturating_sub(**at) >= 60_000).map(|(n, _)| Some(n.clone())).collect(),
        };
        for whose in asked {
            match stopped(app, since, whose.as_deref()).await {
                Ok(newer) => {
                    led = true;
                    if let Some(n) = &whose {
                        left.remove(n);
                    }
                    for n in newer {
                        left.entry(n).or_insert_with(now_ms);
                    }
                }
                Err(e) => eprintln!("runs whose node stopped: {e:#}"),
            }
        }
    }
}

/// Mark the runs still `running` of `whose` (this node's own: those from before it started), or of
/// every node not in the cluster, as stopped; the nodes gone with runs begun under a minute ago,
/// left for later.
pub(crate) async fn stopped(app: &App, since: u64, whose: Option<&str>) -> Result<HashSet<String>> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{DataType, Int64Type, TimestampMicrosecondType};
    let mut newer = HashSet::new();
    if app.log.is_none() || !app.members.keeps_records() {
        return Ok(newer); // (a read-only node writes nothing; a joined page's node keeps the records)
    }
    let live = app.members.nodes();
    let only = whose.map(|n| format!(" AND node = '{}'", n.replace('\'', "''"))).unwrap_or_default();
    // (a run log made before this build has no kind: its rows say null, and it grows at its first line, `append`'s `current`)
    let grown = app.lake.cat.get::<TableMeta>(&table_key(TABLE)).await?.is_some_and(|m| m.to_columns().iter().any(|(c, _)| c == "kind"));
    let new = match grown {
        true => "kind, started_by, attempt, parent",
        false => "NULL AS kind, NULL AS started_by, CAST(NULL AS BIGINT) AS attempt, NULL AS parent",
    };
    let batches = running(app, &format!("id, routine, caller, node, job, args, started, {new}"), &only).await?;
    let mut gone_runs = vec![];
    for b in &batches {
        let text = |i: usize| datafusion::arrow::compute::cast(b.column(i), &DataType::Utf8);
        let (id, routine, caller, node, job, args) = (text(0)?, text(1)?, text(2)?, text(3)?, text(4)?, text(5)?);
        let (kind, started_by, parent) = (text(7)?, text(8)?, text(10)?);
        let (id, routine, caller, node, job, args) = (id.as_string::<i32>(), routine.as_string::<i32>(), caller.as_string::<i32>(), node.as_string::<i32>(), job.as_string::<i32>(), args.as_string::<i32>());
        let (kind, started_by, parent) = (kind.as_string::<i32>(), started_by.as_string::<i32>(), parent.as_string::<i32>());
        let attempt = datafusion::arrow::compute::cast(b.column(9), &DataType::Int64)?;
        let attempt = attempt.as_primitive::<Int64Type>();
        let started = b.column(6).as_primitive::<TimestampMicrosecondType>();
        for r in 0..b.num_rows() {
            let (at, by) = ((started.value(r) / 1000) as u64, node.value(r));
            let gone = match by == app.members.me() {
                true => at < since, // (this address's, from before this node started)
                false if live.iter().any(|n| n == by) => false,
                false => {
                    let old = now_ms().saturating_sub(at) > 60_000; // (else maybe a node just come, not yet heard)
                    if !old {
                        newer.insert(by.to_string());
                    }
                    old
                }
            };
            if gone {
                let why = format!("its node, {by}, stopped while it ran");
                gone_runs.push(Line { id: id.value(r).into(), routine: routine.value(r).into(), caller: caller.value(r).into(), node: by.into(), job: job.is_valid(r).then(|| job.value(r).into()),
                    args: args.value(r).into(), started: at, ended: Some(now_ms()), status: "stopped", notices: None, error: Some(why),
                    kind: kind.is_valid(r).then(|| kind.value(r).into()), started_by: started_by.is_valid(r).then(|| started_by.value(r).into()),
                    attempt: attempt.is_valid(r).then(|| attempt.value(r) as u32), parent: parent.is_valid(r).then(|| parent.value(r).into()), why: None, peak_memory: None });
            }
        }
    }
    // (a run that another node ran again, and ended, since it was read as running is no stopped run: one look at the ids
    // left before each line is written. A task's run whose tick is that run's is the leader's to end, done or not: `due`
    // runs the tick again, and says how it ended)
    let ids: Vec<String> = gone_runs.iter().map(|l| l.id.clone()).collect();
    let left = still_running(app, &ids).await?;
    for line in gone_runs.into_iter().filter(|l| left.contains(&l.id)) {
        if let Some((name, at)) = task_run(&line.id) {
            if app.lake.cat.get::<Tick>(&tick_key(&name)).await?.is_some_and(|t| t.at == at) {
                continue;
            }
        }
        log(app, line, None);
    }
    Ok(newer)
}

/// `columns` of the run log's lines still `running`, those `only` keeps (` AND …`, or nothing): the node's own look at it.
async fn running(app: &App, columns: &str, only: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
    app.query(&format!("SELECT {columns} FROM pondra.runs WHERE status = 'running'{only}"), None, &crate::auth::Principal::node().scope).await
}

/// The ids of `ids` that the run log still has `running`, from one look at it.
async fn still_running(app: &App, ids: &[String]) -> Result<HashSet<String>> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::DataType;
    let mut out = HashSet::new();
    if ids.is_empty() {
        return Ok(out);
    }
    let list = ids.iter().map(|i| format!("'{}'", i.replace('\'', "''"))).collect::<Vec<_>>().join(", ");
    let batches = running(app, "id", &format!(" AND id IN ({list})")).await?;
    for b in &batches {
        let col = datafusion::arrow::compute::cast(b.column(0), &DataType::Utf8)?;
        let col = col.as_string::<i32>();
        out.extend((0..b.num_rows()).filter(|&r| col.is_valid(r)).map(|r| col.value(r).to_string()));
    }
    Ok(out)
}

/// The task and tick of a task's run's id (`task-{name}-{at}`), if it is one.
fn task_run(id: &str) -> Option<(String, u64)> {
    let (name, at) = id.strip_prefix("task-")?.rsplit_once('-')?;
    Some((name.to_string(), at.parse().ok()?))
}

// ---------------------------------------------------------------- tasks

/// A statement run on a schedule, as the catalog keeps it (`j/`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Task {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    /// When it runs (empty for a task that runs `after` others).
    pub schedule: String,
    pub sql: String,
    #[serde(default)]
    pub created_ms: u64,
    /// The tasks it runs after, in the same run of their graph.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
    /// Checked before it runs: false, and the run is `skipped`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    #[serde(default, skip_serializing_if = "TaskOptions::plain")]
    pub with: TaskOptions,
    /// `ALTER TASK … SUSPEND`: no tick of its own until `RESUME`, and a run doesn't run what follows it
    /// (`EXECUTE TASK` runs it, suspended or not, and the tasks after it that aren't suspended).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub suspended: bool,
    /// When `ALTER TASK … RESUME` last started it (ms): its ticks count from then, not from before it was suspended. Not part of
    /// what the owner signs (`what`): RESUME must not break the mark.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub resumed_ms: u64,
    /// Made by the owner of the process that led (`ext::owner()` where `CREATE TASK` ran): `Task::what` signed with that
    /// owner's key (`signed`). Only a process its owner started runs it as the owner (`owners`), so a BACKUP or RESTORE the
    /// owner may run runs there too. The key is the program's for one launch (the shell, `connect()`): once it ends, the
    /// task runs as no one's. A task written any other way (a shell of someone else, a row written by hand) runs as no
    /// one's too. None: made with no owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Made by a project with `[project] schemas`: what every run of it may change (`protect::Fence`, invariant 643), whoever
    /// asks for one. `protect::door` sets it, never the request. None: made by hand, or by a project without the key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<crate::protect::Fence>,
}

/// What a task runs (P3): the SQL its `sql` holds, or a job of an installed extension, which INSTALL makes and only it writes
/// (`EXTENSION JOB maps.sync`: its `sql` is that text, read by `Task::runs`). Neither name has a `.`, so the first one parts them.
pub(crate) enum Runs<'a> {
    Sql(&'a str),
    Job { extension: &'a str, job: &'a str },
}

impl Runs<'_> {
    /// The `sql` a job's task holds: `EXTENSION JOB ` then the extension and the job, apart by the one `.`.
    pub(crate) fn text(extension: &str, job: &str) -> String { format!("EXTENSION JOB {extension}.{job}") }
}

impl Task {
    /// `scope`, held to its fence: what each statement and value of a run asks with.
    fn held(&self, scope: &crate::rights::Scope) -> crate::rights::Scope {
        match &self.fence {
            Some(f) => scope.clone().fenced(f.clone()),
            None => scope.clone(),
        }
    }

    /// What it runs (`Runs`): a job, when its `sql` is an `EXTENSION JOB` text, else its statement. Read from `sql` alone, so an
    /// older leader's record needs no field it doesn't know.
    pub(crate) fn runs(&self) -> Runs<'_> {
        match self.sql.strip_prefix("EXTENSION JOB ").and_then(|rest| rest.split_once('.')) {
            Some((extension, job)) => Runs::Job { extension, job },
            None => Runs::Sql(&self.sql),
        }
    }

    /// What its owner signs (`signed`): all of it but its mark, `suspended`, which ALTER TASK changes and which says only
    /// whether it runs, never what it does, and its lasting id, which the catalog's write gives it after the signing.
    /// `name` is its catalog name (`task_key`'s).
    fn what(&self, name: &str) -> String { format!("task\x1f{name}\x1f{}", serde_json::to_string(&Task { owner: None, suspended: false, resumed_ms: 0, object_id: Default::default(), ..self.clone() }).unwrap_or_default()) }
}

/// `WITH (retries = 2, retry_delay = '1 minute', timeout = '1 hour', on_failure = notify)`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct TaskOptions {
    /// Runs again after a failure, with the same job (what it wrote lands once).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub retries: u64,
    /// Seconds between tries (10 by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_delay: Option<u64>,
    /// Seconds a try may take.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    /// A procedure called with the task's name and its error when it fails for good.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<String>,
}

fn is_zero(n: &u64) -> bool { *n == 0 }

impl TaskOptions {
    fn plain(&self) -> bool { *self == TaskOptions::default() }
}

/// The tick a task last took on (a scheduled task's own; a following task's, its graph's), whether
/// it finished, and how (`jt/`).
#[derive(Serialize, Deserialize, Clone, Default)]
struct Tick {
    at: u64,
    done: bool,
    /// When the run ended (ms), so after every row it wrote: a view that follows the task moves for no later change
    /// (`rerun::after_tick`). 0: still running, or from before it was kept.
    #[serde(default, skip_serializing_if = "is_zero")]
    ended: u64,
    /// ok, failed or skipped (None: ok, from before graphs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    /// `RETURN`'s value, as SQL (`pondra.result`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<String>,
    /// The run's values, worked out once when the tick is claimed: what `EXECUTE TASK … (day => …)`
    /// gave, then the first task's `DECLARE PARAMETER` defaults. Every task in the run gets them.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    params: HashMap<String, serde_json::Value>,
    /// Claimed by `EXECUTE TASK`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    asked: bool,
    /// The owner's: `Tick::what` signed (`signed`) by `EXECUTE TASK` from the owner's door, by the scheduler for its owner's
    /// task, and again when the owner's run ends. A run reaches the owner's disk only with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
}

impl Tick {
    /// Ended, and well enough for what follows it.
    fn passed(&self) -> bool { self.done && matches!(self.status.as_deref(), None | Some("ok" | "skipped")) }

    /// What the owner signs of a tick (`signed`): its time, values, status and result (another task's `pondra.result` reads it).
    fn what(&self, name: &str) -> String {
        let values = serde_json::to_string(&self.params.iter().collect::<std::collections::BTreeMap<_, _>>()).unwrap_or_default(); // (a map's own order is random)
        format!("tick\x1f{name}\x1f{}\x1f{}\x1f{values}\x1f{}\x1f{}", self.at, self.done, self.status.as_deref().unwrap_or(""), self.result.as_deref().unwrap_or(""))
    }

    /// Is this run the task owner's (`ext::scope`, so a folder on the owner's disk is theirs to write)? Both marks must be the
    /// owner's (`owners`): the task's and the tick's. A scheduled tick of the owner's task is signed by the scheduler; an asked
    /// one only when the owner asked (EXECUTE TASK from the owner's door), so a superuser's ask never reaches the owner's disk.
    fn as_owner(&self, lake: &Lake, name: &str, task: &Task) -> bool { owners(lake, task.owner.as_deref(), &task.what(name)) && owners(lake, self.owner.as_deref(), &self.what(name)) }
}

/// A task (`Task`), by name: a statement run on a schedule, or after other tasks.
pub const TASKS: Of<Task> = Of::new("j/");
pub fn task_key(name: &str) -> String { TASKS.key(name) }
/// A task's last tick (`Tick`): when it last ran, and how.
const LAST_TICKS: Of<Tick> = Of::new("jt/");
pub(crate) fn tick_key(name: &str) -> String { LAST_TICKS.key(name) }

/// The tasks' runs in the catalog (`records`), beside the task kind's `j/`.
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: LAST_TICKS.prefix, owner: "runs", holds: "a task's last tick: when it last ran (tick_key)" }];

/// `what`, signed with the key of the program that started this process's node on `lake` (`Lake::owner_key`), as hex;
/// None when no program did. The lake's URL is signed too, so a mark copied into a restored or branched lake holds there
/// for no one. A task's owner and a tick's are kept so (invariant 260).
fn signed(lake: &Lake, what: &str) -> Option<String> {
    let key = lake.owner_key.get()?;
    Some(crate::text::hex(&crate::crypto::hmac_sha256(key.as_bytes(), format!("{}\x1f{what}", lake.url).as_bytes())))
}

/// A dropped task's records (`undrop::Kept`) without its owner's marks, its own and its last tick's: undropped by anyone
/// but the owner (`ext::owner`), it runs as a task they made would, as no one's, never in the owner's scope (`as_owner`).
pub(crate) fn unmark(records: &mut [(String, serde_json::Value)]) {
    for (_, v) in records.iter_mut().filter(|(k, _)| k.starts_with("j/") || k.starts_with("jt/")) {
        if let Some(o) = v.as_object_mut() {
            o.remove("owner");
        }
    }
}

/// Is `mark` `what` signed by this process's owner (`signed`)? Compared in constant time.
fn owners(lake: &Lake, mark: Option<&str>, what: &str) -> bool { mark.zip(signed(lake, what)).is_some_and(|(m, s)| crate::crypto::same(m.as_bytes(), s.as_bytes())) }

pub const USAGE: &str = "CREATE TASK name SCHEDULE 'cron 0 2 * * * UTC' | '5 minutes' | AFTER task, … [WHEN condition] [WITH (retries = 2, retry_delay = '1 minute', timeout = '1 hour', on_failure = procedure)] AS statement";

/// Is `text` a schedule a task can run on: one `every` reads, that comes at some time? Refused 22023 otherwise, saying why.
/// A task's SCHEDULE and an extension's job's `every` are both read here, so both are refused alike.
pub fn schedule_ok(text: &str) -> Result<()> {
    // (a schedule the user wrote wrong is 22023, not a server error: what it takes is in the message)
    let e = every(text).map_err(|e| crate::codes::coded("22023", format!("SCHEDULE: {e:#}")))?;
    if next_after(&e, now_ms()) == u64::MAX {
        return Err(crate::codes::coded("22023", format!("SCHEDULE {text:?} never comes: no day in the next 25 years has it")));
    }
    Ok(())
}

/// The rest of `CREATE TASK` (`sql`: the whole statement): its name, `SCHEDULE [=] '…'` or `AFTER
/// a, b`, `WHEN cond`, `WITH (…)` and `AS` what it runs, as written (a script too).
pub fn task(p: &mut Parser, sql: &str) -> Result<(String, Task)> {
    let _ = p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let name = crate::text::object(&p.parse_object_name(false)?);
    let mut task = Task::default();
    if crate::routines::word(p, "schedule") {
        let _ = p.consume_token(&Token::Eq);
        task.schedule = crate::routines::text_of(p)?.context("the schedule is a string: SCHEDULE '5 minutes'")?;
        schedule_ok(&task.schedule)?;
    } else if crate::routines::word(p, "after") {
        loop {
            task.after.push(crate::text::object(&p.parse_object_name(false)?));
            pipeline_words(p)?; // (`AFTER a ON FAILURE`, `AFTER a ALWAYS`, `AFTER ANY FAILED`: `any` and `all` read as names)
            if !p.consume_token(&Token::Comma) {
                break;
            }
        }
    } else {
        pipeline_words(p)?; // (`ON FAILURE OF a`, `ALWAYS`, `ON FILES`, `ON CHANGE OF`, where a task's SCHEDULE or AFTER goes)
        // (the head, before its AS: Snowflake's `SCHEDULE = '…'` or a WAREHOUSE, said with what Pondra's are)
        let lower = sql.to_ascii_lowercase();
        let head = lower.split(" as ").next().unwrap_or_default();
        let eq = |word: &str| head.split_once(word).is_some_and(|(_, rest)| rest.trim_start().starts_with('='));
        if eq("schedule") || eq("warehouse") {
            return Err(crate::codes::coded("42601", "SCHEDULE '…' or AFTER task is missing (SCHEDULE takes no `=`: SCHEDULE '60 minutes'; a WAREHOUSE isn't Pondra's: the node runs its tasks)"));
        }
        bail!("SCHEDULE '…' or AFTER task is missing");
    }
    if p.parse_keyword(Keyword::WHEN) {
        task.when = Some(crate::text::print(&crate::parsed::next_expression(p)?));
    }
    if p.parse_keyword(Keyword::WITH) {
        task.with = task_options(p)?;
    }
    ensure!(p.parse_keyword(Keyword::AS), "AS statement is missing");
    let rest = offset(sql, p.peek_token().span.start);
    let quoted = crate::routines::text_of(p)?;
    let body = match &quoted {
        None => sql[rest..].trim(),
        Some(text) => {
            let _ = p.consume_token(&Token::SemiColon);
            ensure!(p.peek_token().token == Token::EOF, "nothing comes after a statement in quotes: found {}", p.peek_token());
            text.trim()
        }
    };
    task.sql = body.strip_suffix(';').unwrap_or(body).trim_end().to_string();
    ensure!(!task.sql.is_empty(), "AS statement is missing");
    Ok((name, task))
}


/// A pipeline's words in a task's head, refused by name (0A000): a step's `ON FAILURE [OF step]` and `ALWAYS` (and the older
/// `FAILED`), after a task's AFTER or in its place (`kept::ON_FAILURE`); a pipeline's `ON FILES` and `ON CHANGE OF`
/// (`kept::ON_FILES`).
fn pipeline_words(p: &mut Parser) -> Result<()> {
    use crate::routines::word;
    if word(p, "failed") || word(p, "always") {
        return Err(crate::codes::coded("0A000", crate::kept::ON_FAILURE));
    }
    if word(p, "on") {
        if word(p, "failure") {
            return Err(crate::codes::coded("0A000", crate::kept::ON_FAILURE));
        }
        if word(p, "files") || word(p, "change") {
            return Err(crate::codes::coded("0A000", crate::kept::ON_FILES));
        }
    }
    Ok(())
}

/// Where a token starts in `sql` (sqlparser counts lines and characters from 1).
pub(crate) fn offset(sql: &str, at: datafusion::sql::sqlparser::tokenizer::Location) -> usize {
    let mut from = 0;
    for (n, line) in sql.split_inclusive('\n').enumerate() {
        if n + 1 == at.line as usize {
            return from + line.char_indices().nth((at.column as usize).saturating_sub(1)).map_or(line.len(), |(i, _)| i);
        }
        from += line.len();
    }
    sql.len()
}

/// A task's `WITH (…)`: each option by name; an unknown one refused.
fn task_options(p: &mut Parser) -> Result<TaskOptions> {
    let mut o = TaskOptions::default();
    p.expect_token(&Token::LParen)?;
    loop {
        let k = p.parse_identifier()?.value.to_lowercase();
        p.expect_token(&Token::Eq)?;
        let v = match p.next_token().token {
            Token::SingleQuotedString(s) | Token::Number(s, _) => s,
            Token::Word(w) => w.value,
            t => bail!("{k}: a value, not {t} (a number, a word or 'text' in quotes, such as 3, immutable or '10 minutes')"),
        };
        let secs = |v: &str| -> Result<u64> {
            match v.parse::<u64>() {
                Ok(n) => Ok(n),
                Err(_) => match every(v)? {
                    Every::Seconds(s) => Ok(s),
                    Every::Cron(..) => bail!("{k}: how long ('10 minutes', or seconds), not a schedule"),
                },
            }
        };
        match k.as_str() {
            "retries" => o.retries = v.parse().with_context(|| format!("retries: how many times, not {v:?}"))?,
            "retry_delay" => o.retry_delay = Some(secs(&v)?),
            "timeout" => o.timeout = Some(secs(&v)?.max(1)),
            "on_failure" => o.on_failure = Some(v),
            _ => bail!("WITH ({k} …): retries, retry_delay, timeout or on_failure"),
        }
        if p.consume_token(&Token::RParen) {
            return Ok(o);
        }
        p.expect_token(&Token::Comma)?;
    }
}

/// `EXECUTE TASK name [(day => value, …)]`: its name and the values' SQL, if `sql` is one.
pub fn execute_of(sql: &str) -> Option<(String, Vec<(String, String)>)> {
    static HEAD: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^\s*execute\s+task\b").expect("a regex"));
    if crate::text::head(sql) != "execute" || !HEAD.is_match(crate::text::first_word(sql)) {
        return None;
    }
    let mut p = Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(crate::text::first_word(sql)).ok()?;
    p.next_token();
    p.next_token();
    let name = crate::text::object(&p.parse_object_name(false).ok()?);
    let mut args = vec![];
    if p.consume_token(&Token::LParen) && !p.consume_token(&Token::RParen) {
        loop {
            let k = p.parse_identifier().ok()?.value.to_lowercase();
            let _ = p.consume_token(&Token::RArrow) || p.consume_token(&Token::Assignment) || p.consume_token(&Token::Eq);
            args.push((k, crate::text::print(&crate::parsed::next_expression(&mut p).ok()?)));
            if p.consume_token(&Token::RParen) {
                break;
            }
            p.expect_token(&Token::Comma).ok()?;
        }
    }
    let _ = p.consume_token(&Token::SemiColon);
    matches!(p.peek_token().token, Token::EOF).then_some((name, args))
}

/// A run's values, worked out once, as its tick is claimed: `given` (what `EXECUTE TASK` gave), then
/// each `DECLARE PARAMETER` of the task in the order it declares them, so a later default may use an
/// earlier one (a given value is cast to its type first). A parameter with no default and no value
/// is left to the task's own DECLARE, which says it is required. One that fails stops there, and it
/// and the rest are left out: the task's own DECLARE works them out when it runs, and its error is the
/// run's.
async fn values(app: &App, task: &Task, given: HashMap<String, serde_json::Value>, scope: &crate::rights::Scope) -> HashMap<String, serde_json::Value> {
    let (scope, mut out) = (&task.held(scope), given.clone());
    let parameters: Vec<_> = crate::vars::parameters(&task.sql).into_iter().filter(|p| p.declared).collect();
    let worked_out = crate::vars::own(given.clone(), async {
        for p in parameters {
            if p.default.is_none() && !given.contains_key(&p.name) {
                continue;
            }
            let name = p.name.clone();
            let change = crate::vars::Change::Declare { name: name.clone(), ty: p.ty, default: p.default, parameter: true };
            if crate::vars::apply(app, change, scope).await.is_err() {
                break;
            }
            let Some(var) = crate::vars::get(&name) else { break };
            if !given.contains_key(&name) {
                out.insert(name, serde_json::json!({"sql": var.sql}));
            }
        }
    });
    crate::temp::SESSION.scope(None, worked_out).await; // (the run has no session: a caller's search path, settings and temp tables don't count)
    out
}

/// The task `name` and the tasks after it, through any number of steps: what a run of it runs.
fn graph<'a>(all: &'a [(String, Task)], name: &str) -> Vec<&'a Task> {
    let mut names = vec![name.to_string()];
    while let Some((n, _)) = all.iter().find(|(n, t)| !names.contains(n) && t.after.iter().any(|a| names.contains(a))) {
        names.push(n.clone());
    }
    all.iter().filter(|(n, _)| names.contains(n)).map(|(_, t)| t).collect()
}

/// The parameters a graph's values may give: those its tasks (`graph`) declare or use (in their SQL or their `WHEN`). A run's
/// values go to the whole graph (`tools/harness.py`'s `tasks()`).
fn graph_params(all: &[(String, Task)], name: &str) -> Vec<String> {
    let texts = graph(all, name).into_iter().flat_map(|t| std::iter::once(t.sql.as_str()).chain(t.when.as_deref()));
    texts.flat_map(crate::vars::parameters).map(|p| p.name).collect()
}

/// `EXECUTE TASK name (…)`: its values worked out once, here, as the caller, then the leader
/// claims a tick for it now (`Ddl::ExecuteTask`).
pub async fn execute(app: &App, name: String, args: Vec<(String, String)>, who: Who) -> Result<Answer> {
    let asked = |params: HashMap<String, serde_json::Value>| crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::ExecuteTask { name: name.clone(), params }]);
    crate::rights::may_write(&who.asker(), &asked(HashMap::new()))?; // (before its values: a caller who may not run it runs none of their queries)
    // (a value the graph doesn't take is refused by name, before any query runs: a typo would otherwise be taken without a word)
    if let Some(local) = crate::ddl::local(&app.lake, &name) {
        let all = tasks(&app.lake).await?;
        if all.iter().any(|(n, _)| *n == local) {
            let takes = graph_params(&all, &local);
            if let Some((k, _)) = args.iter().find(|(k, _)| !takes.contains(k)) {
                let list = if takes.is_empty() { "no parameter".to_string() } else { takes.join(", ") };
                return Err(crate::codes::coded("42703", format!("EXECUTE TASK {name}: no task of its graph takes {k}; it takes {list}")));
            }
        }
    }
    let mut params = HashMap::new();
    if !args.is_empty() {
        let select = args.iter().map(|(k, v)| format!("({v}) AS {}", crate::text::quoted(k))).collect::<Vec<_>>().join(", ");
        let rows = Box::pin(app.query(&format!("SELECT {select}"), Some("0"), &who.scope)).await?;
        let row = datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?;
        params = crate::routines::values_of(&row)?;
    }
    let task = match crate::ddl::local(&app.lake, &name) {
        Some(local) => app.lake.cat.get::<Task>(&task_key(&local)).await?,
        None => None,
    };
    if let Some(task) = task {
        params = values(app, &task, params, &who.scope).await;
    }
    Ok(Answer::done(crate::write::on_node_as(app, asked(params), None, who.files, &who.asker()).await?))
}

/// Leader: claim a tick now for `EXECUTE TASK` (the scheduler runs it, and what follows it).
pub async fn execute_task(lake: &Lake, name: &str, params: HashMap<String, serde_json::Value>) -> Result<serde_json::Value> {
    let name = crate::ddl::local(lake, name).ok_or_else(|| crate::codes::coded("0A000", format!("{name}: not this lake's")))?;
    ensure!(lake.cat.get::<Task>(&task_key(&name)).await?.is_some(), crate::codes::coded("42704", format!("no task {name}")));
    let last = lake.cat.get::<Tick>(&tick_key(&name)).await?;
    if let Some(t) = last.as_ref().filter(|t| !t.done) {
        return Err(crate::codes::coded("55006", format!("task {name} is running (run task-{name}-{}): EXECUTE TASK once it ends", t.at)));
    }
    // (past the making of each task of its graph, which count their runs from it (`due`): one made in this same millisecond, or by
    // a leader whose clock was ahead, waited for ever for the run that asked for it)
    let made = graph(&tasks(lake).await?, &name).into_iter().map(counts_from).max().unwrap_or(0);
    let at = now_ms().max(made + 1).max(last.map_or(0, |t| t.at + 1));
    // (the leader's own context, as `create_task`'s: a forwarded EXECUTE is none of the owner's)
    let mut tick = Tick { at, params, asked: true, ..Default::default() };
    tick.owner = crate::ext::owner().then(|| signed(lake, &tick.what(&name))).flatten();
    lake.cat.commit(vec![(tick_key(&name), json(&tick))], &[]).await?;
    crate::jobs::ask(lake, TICKS);
    Ok(serde_json::json!({"task": name, "run": format!("task-{name}-{at}")}))
}

/// A materialized view's `AFTER` (M17, `rerun::run_all`): the latest run of `tasks`' graph (its tick, ms) that each of them
/// ended well in, and when the last of them ended (0: one didn't say, `Tick::ended`). None while one hasn't, or they are in
/// different runs yet.
pub async fn ended_well(lake: &Lake, tasks: &[String]) -> Result<Option<(u64, u64)>> {
    let mut run: Option<(u64, u64)> = None;
    for a in tasks {
        let Some(t) = lake.cat.get::<Tick>(&tick_key(a)).await?.filter(Tick::passed) else { return Ok(None) };
        run = match run {
            Some((at, _)) if at != t.at => return Ok(None),
            Some((at, end)) if end > 0 && t.ended > 0 => Some((at, end.max(t.ended))),
            Some((at, _)) => Some((at, 0)),
            None => Some((t.at, t.ended)),
        };
    }
    Ok(run)
}

/// Leader: `ALTER TASK name SUSPEND | RESUME`.
pub async fn alter_task(lake: &Lake, name: &str, suspended: bool) -> Result<serde_json::Value> {
    let name = crate::ddl::local(lake, name).ok_or_else(|| crate::codes::coded("0A000", format!("{name}: not this lake's")))?;
    let mut task = lake.cat.get::<Task>(&task_key(&name)).await?.ok_or_else(|| crate::codes::coded("42704", format!("no task {name}")))?;
    if task.suspended && !suspended {
        task.resumed_ms = now_ms(); // (its ticks count from the RESUME: the ones it missed while suspended don't run at once)
    }
    task.suspended = suspended;
    lake.cat.commit(vec![(task_key(&name), json(&task))], &[]).await?;
    Ok(serde_json::json!({"task": name, "state": if suspended { "suspended" } else { "started" }}))
}

/// The scheduled tasks a task's graph starts from, through what it follows; refused if it would
/// follow itself, or what it follows starts from two (they would never run in one graph's run).
fn roots(all: &HashMap<String, Task>, name: &str, task: &Task, seen: &mut Vec<String>) -> Result<HashSet<String>> {
    if task.after.is_empty() {
        return Ok(HashSet::from([name.to_string()]));
    }
    ensure!(!seen.iter().any(|s| s == name), crate::codes::coded("42P17", format!("AFTER: {} would follow itself", seen.join(" → "))));
    seen.push(name.to_string());
    let mut out = HashSet::new();
    for a in &task.after {
        let t = all.get(a).ok_or_else(|| crate::codes::coded("42704", format!("AFTER {a}: no task {a}")))?;
        out.extend(roots(all, a, t, seen)?);
    }
    seen.pop();
    Ok(out)
}

/// The one schedule that the tasks `after` start from, through what they follow (`roots`): refused (42P17) unless there is
/// exactly one, as they would never run in one graph's run. Nothing to check when `after` is empty.
pub(crate) fn one_start(all: &HashMap<String, Task>, after: &[String]) -> Result<()> {
    if after.is_empty() {
        return Ok(());
    }
    let mut graphs = HashSet::new();
    for a in after {
        let t = all.get(a).ok_or_else(|| crate::codes::coded("42704", format!("AFTER {a}: no task {a}")))?;
        graphs.extend(roots(all, a, t, &mut vec![])?);
    }
    if graphs.len() != 1 {
        return Err(crate::codes::coded("42P17", format!("AFTER: those tasks start from {} different schedules, so they never run in one graph's run", graphs.len())));
    }
    Ok(())
}

/// Is this lake a branch? A branch's tasks wait for `ALTER TASK … RESUME`, as those it was cloned with do (`branch::make`):
/// nothing in a branch reaches the outside on its own (`create_task`, and an extension's jobs too: `ext_jobs`).
pub(crate) async fn in_branch(lake: &Lake) -> Result<bool> { Ok(lake.cat.get::<crate::branch::Bases>(crate::branch::BASES).await?.is_some()) }

/// Refuses a change to a task that is an installed extension's job (2BP01): INSTALL and UNINSTALL make and remove those, and
/// SUSPEND, RESUME and EXECUTE go on as they do. It holds only while that extension is installed and still lists the job: an
/// older leader's UNINSTALL leaves its tasks behind, and those are any task.
pub(crate) async fn refuse_job(lake: &Lake, name: &str, task: &Task) -> Result<()> {
    let Runs::Job { extension, job } = task.runs() else { return Ok(()) };
    let listed = crate::extension::listed(lake).await?.iter().any(|(n, r)| n == extension && r.jobs.iter().any(|j| j.name == job));
    match listed {
        true => Err(crate::codes::coded("2BP01", format!("task {} is the extension {extension}'s job: ALTER TASK {} SUSPEND stops it, UNINSTALL {extension} removes it", crate::objects::name_sql(name), crate::objects::name_sql(name)))),
        false => Ok(()),
    }
}

/// Leader: keep a task (`ddl::apply`); its first tick is the first after now.
pub async fn create_task(lake: &Lake, name: &str, mut task: Task, replace: bool) -> Result<serde_json::Value> {
    let name = crate::ddl::new_name(lake, name).await?;
    let old = lake.cat.get::<Task>(&task_key(&name)).await?;
    ensure!(replace || old.is_none(), "task {name} already exists (CREATE OR REPLACE TASK)");
    if let Runs::Job { .. } = task.runs() {
        return Err(crate::codes::coded("42501", "EXTENSION JOB is written by INSTALL alone"));
    }
    if let Some(o) = &old {
        refuse_job(lake, &name, o).await?;
    }
    if task.fence.is_some() {
        let raised = crate::format::require(lake, crate::format::FENCED, "a task of a project with [project] schemas").await;
        raised.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))?;
    }
    // (one replaced keeps the state it had, in a branch)
    let branch = in_branch(lake).await?;
    if branch {
        task.suspended = old.map_or(true, |o| o.suspended);
    }
    let mut all: HashMap<String, Task> = tasks(lake).await?.iter().cloned().collect();
    for a in task.after.iter_mut() {
        *a = crate::ddl::local(lake, a).ok_or_else(|| crate::codes::coded("0A000", format!("AFTER {a}: not this lake's: name one of its own")))?;
    }
    all.insert(name.clone(), task.clone());
    one_start(&all, &task.after)?;
    for (other, t) in all.iter().filter(|(n, t)| **n != name && t.after.contains(&name)) {
        roots(&all, other, t, &mut vec![])?; // (replaced: what follows it still has one start, no loop)
    }
    task.created_ms = now_ms();
    task.owner = crate::ext::owner().then(|| signed(lake, &task.what(&name))).flatten(); // (what the request says is not taken: this is the leader's own context)
    lake.cat.commit(vec![(task_key(&name), json(&task))], &[]).await?;
    let next = every(&task.schedule).ok().filter(|_| task.after.is_empty() && !task.suspended).map(|e| next_after(&e, task.created_ms));
    let mut out = serde_json::json!({"task": name, "next": next, "after": task.after});
    if branch && task.suspended {
        out["notice"] = format!("task {name} is suspended: a branch's tasks run after ALTER TASK {name} RESUME").into();
    }
    Ok(out)
}

/// `DROP TASK name`, by `by`: a scheduled task (`j/`) or a streaming one made over HTTP (`k/`, `tasks.rs`).
pub async fn drop_task(lake: &Lake, name: &str, if_exists: bool, by: &str) -> Result<serde_json::Value> {
    let name = crate::ddl::local(lake, name).ok_or_else(|| crate::codes::coded("0A000", format!("{name}: not this lake's")))?;
    let old = lake.cat.get::<Task>(&task_key(&name)).await?;
    let (streaming, scheduled) = (crate::tasks::exists(lake, &name).await?, old.is_some());
    if !streaming && !scheduled {
        ensure!(if_exists, crate::codes::coded("42704", format!("no task {name}")));
        return Ok(serde_json::json!({"dropped": false}));
    }
    if let Some(o) = &old {
        refuse_job(lake, &name, o).await?;
    }
    if scheduled {
        let waiting = crate::ddl::waiting(lake, &name).await?;
        ensure!(waiting.is_empty(), crate::ddl::still_used(&name, "waited for", &waiting, None));
        // (kept to be undropped with its last tick: UNDROP gives back this record equal (undrop.rs), `resumed_ms` too, so a task
        // undropped counts its ticks from the RESUME it had, not from the UNDROP)
        let keys = [task_key(&name), tick_key(&name)];
        lake.cat.commit(crate::undrop::aside(lake, "task", &name, &keys, by).await?, &keys).await?;
    }
    if streaming {
        crate::tasks::drop_task(lake, &name).await?;
    }
    Ok(serde_json::json!({"task": name, "dropped": true}))
}

/// This lake's tasks, read again only after a commit.
pub(crate) async fn tasks(lake: &Lake) -> Result<Arc<Vec<(String, Task)>>> {
    let kept = lake.state::<Kept>()?;
    kept.tasks.get(lake.cat.version(), || async { Ok(Arc::new(TASKS.all(&lake.cat).await?)) }).await
}

/// The job kind of the tasks' ticks (`app::KINDS`): on the leader, one look runs each task's tick that is due and not
/// running here (`ticks`). Woken every 500 ms, by an `EXECUTE TASK` and by a tick's end (`jobs::ask`, `Ran`).
pub(crate) const TICKS: &str = "task ticks";

/// A task's tick's run, as the run log has it (a tick run again after a failover is the same run: its row, ended).
fn run_id(name: &str, at: u64) -> String {
    format!("task-{name}-{at}")
}

/// The run of its graph a task's tick is part of (`Started::parent`): its first task's, `task-{first}-{at}`. None for a
/// task that follows none: its run is the first.
fn parent(all: &[(String, Task)], name: &str, task: &Task, at: u64) -> Option<String> {
    if task.after.is_empty() {
        return None;
    }
    let all: HashMap<String, Task> = all.iter().cloned().collect();
    let first = roots(&all, name, task, &mut vec![]).ok()?.into_iter().next()?;
    Some(run_id(&first, at))
}

/// Leader: one look at the tasks: each one whose tick is due, and none running here, is run aside as its own job, for as
/// long as this node leads (a new leader is a new process). The runner holds back a backup's look.
pub(crate) async fn ticks(app: App) -> Result<()> {
    let all = tasks(&app.lake).await?;
    let kept = app.lake.state::<Kept>()?;
    kept.ticking.retain_idle(|job| job.strip_prefix("task:").is_some_and(|n| all.iter().any(|(name, _)| name == n))); // (a dropped task's: 12-09 audit L3)
    for (name, task) in all.iter() {
        let job = format!("task:{name}");
        if kept.ticking.with(&job, |r| r.running) == Some(true) {
            continue; // (a tick still running: the next waits for it)
        }
        let tick = match due(&app, name, task, &all).await {
            Ok(Some(t)) => t,
            Ok(None) => continue,
            Err(e) => {
                eprintln!("task {name}: {e:#}");
                continue;
            }
        };
        let Some(turn) = kept.ticking.take(&job, name, |_| (), |_| true) else { continue }; // (None: it started meanwhile)
        let as_owner = tick.as_owner(&app.lake, name, task);
        let (app, name, task) = (app.clone(), name.clone(), task.clone());
        let ran = Ran(turn, app.lake.clone()); // (let go even if the tick panics: else it never ran again here)
        let parent = parent(&all, &name, &task, tick.at);
        let n = app.lake.node.clone();
        n.tasks.spawn_node(crate::spawns::Vital::Own, async move {
            // (as the task's owner, an asked run only when the owner asked: `Tick::as_owner`; the node's own work, which
            // no request asked for)
            crate::ext::scope(as_owner, run_tick(&app, &name, &task, tick, parent)).await;
            drop(ran);
        });
    }
    Ok(())
}

/// A task's tick running on this leader: when it ends, however it ends, the task may run again and what follows it, tasks
/// and views, is looked at (`jobs::ask`, once its turn is given back).
struct Ran(crate::jobs::Turn<()>, Arc<Lake>);

impl Drop for Ran {
    fn drop(&mut self) {
        self.0.end(|_| ());
        for kind in [TICKS, crate::rerun::LOOK] {
            crate::jobs::ask(&self.1, kind); // (the look it causes sees the task free)
        }
    }
}

/// One try of a task's run (`run_tick`): its SQL as the node's own, or its extension's job as the job's role, which is read
/// now, so a grant made between tries counts (`job_who`). A job is asked for its SQL and carried out as `ext_host` does it,
/// under the run's id `id`.
async fn attempt(app: &App, runs: &Runs<'_>, sql: &str, tick: &Tick, id: &str, who: &Who) -> Result<crate::answer::Whole> {
    match runs {
        Runs::Sql(_) => {
            let req = crate::routines::Request { sql: sql.to_string(), params: tick.params.clone(), ..Default::default() };
            crate::statement::run_rows(app, req, crate::statement::How { job: Some(id), ..crate::statement::How::NONE }, who.clone()).await
        }
        Runs::Job { extension, job } => {
            let role = job_who(&app.lake, extension).await?;
            let host = crate::extension::Hosts::get().ok_or_else(|| crate::codes::coded("0A000", crate::extension::no_host()))?;
            (host.job)(app, extension, job, &role, Some(id.to_string())).await?.whole().await
        }
    }
}

/// The role an installed extension's job runs as, read at the start of each try: the extension's own role, signed in as itself
/// at the task's door, so the job is its role's and no node's (`rights.rs`). A role that signs in is refused (55000): only a
/// role runs a job.
async fn job_who(lake: &Lake, extension: &str) -> Result<Who> {
    if crate::users::signs_in(lake, extension).await? {
        return Err(crate::codes::coded("55000", format!("{extension} signs in as a user: only a role runs a job, and the job's role is {extension}")));
    }
    let p = crate::users::principal(lake, extension).await?.at("task", None);
    Ok(Who::signed(p.clone(), p.role, false))
}

/// Run a task's tick: `WHEN`, then what it runs, with its graph's values and the results of the
/// tasks before it, tried again as `retries` says (the same job: what a try wrote lands once), each
/// try within `timeout`; then its line in the run log, then the tick marked done, with how it went.
async fn run_tick(app: &App, name: &str, task: &Task, tick: Tick, parent: Option<String>) {
    let job = format!("task:{name}:{}", tick.at);
    let runs = task.runs();
    let node = crate::auth::Principal::node();
    let who = Who { by: None, scope: task.held(&node.scope), ..Who::signed(node, Role::Admin, false) }; // (the schedule's: the node's own, signed in by no one)
    // (what started it: the tick it followed, when its graph's ended well at this tick, else an ask, else its own tick. An
    // EXECUTE TASK on a follower is asked, and names no parent run: its graph's run never happened)
    let followed = !task.after.is_empty() && ended_well(&app.lake, &task.after).await.ok().flatten().is_some_and(|(at, _)| at == tick.at);
    let by = match (followed, tick.asked) {
        (true, _) => format!("after {}", task.after.iter().map(|a| run_id(a, tick.at)).collect::<Vec<_>>().join(", ")),
        (false, true) => "asked".to_string(),
        (false, false) => format!("tick {}", tick.at),
    };
    let how = Started { by: Some(by), attempt: Some(1), parent: parent.filter(|_| followed), ..Started::of("task") };
    // (a tick run again after a failover is the same run: its row, ended)
    let args = serde_json::to_string(&tick.params).unwrap_or_else(|_| "{}".into()); // (the run's values, as pondra.runs' args)
    let mut run = Run::open(app, Line::new(app, name, "schedule".into(), Some(job.as_str()), args, Some(run_id(name, tick.at)), how));
    let (caller, mut heard) = (format!("task:{name}"), vec![]);
    let skip = match &task.when {
        None => Ok(false),
        Some(cond) => {
            let check = format!("SELECT 1 AS t WHERE ({})", results(&app.lake, cond, tick.at).await);
            let check = crate::statement::run_rows(app, crate::routines::Request { sql: check, params: tick.params.clone(), ..Default::default() }, crate::statement::How::NONE, who.clone());
            let (out, said) = crate::routines::with_notices(CALLER.scope(caller.clone(), check)).await;
            heard.extend(said.iter().map(ToString::to_string));
            out.map(|w| !(w.is_rows() && w.rows.iter().any(|b| b.num_rows() > 0))).map_err(|e| e.context("WHEN"))
        }
    };
    let out = match skip {
        Ok(true) => Ok(None),
        Err(e) => Err(e),
        Ok(false) => {
            let sql = match runs {
                Runs::Sql(text) => results(&app.lake, text, tick.at).await,
                Runs::Job { .. } => String::new(),
            };
            let mut tries = 0;
            loop {
                let go = CALLER.scope(caller.clone(), attempt(app, &runs, &sql, &tick, &job, &who));
                let (out, said) = crate::routines::with_notices(async {
                    match task.with.timeout {
                        Some(s) => crate::landing::unless(crate::landing::Landing::inside(), Box::pin(go), tokio::time::sleep(Duration::from_secs(s))).await.unwrap_or_else(|| Err(anyhow::anyhow!("timed out after {s} s"))),
                        None => go.await,
                    }
                })
                .await;
                heard.extend(said.iter().map(ToString::to_string));
                match out {
                    Err(e) if tries < task.with.retries => {
                        tries += 1;
                        run.tried(tries as u32 + 1);
                        let wait = task.with.retry_delay.unwrap_or(10);
                        heard.push(format!("try {tries} failed ({e:#}); again in {wait} s"));
                        tokio::time::sleep(Duration::from_secs(wait)).await;
                    }
                    other => break other.map(Some),
                }
            }
        }
    };
    // A task that runs as no one's is refused a path on the server's own disk (`ext::owners_only`): one made before tasks
    // carried their owner's mark (#308), or by another, says how it becomes the owner's (audit 11-01 L11).
    // (a job's role sees a table it has no privilege on as no table at all, 42P01, by design (`rights::may`): that is the missing
    // GRANT too, so the job's hint names it)
    let out = out.map_err(|e| match (crate::codes::of(&e), runs) {
        (code @ ("42501" | "42P01"), Runs::Job { extension, job }) => crate::codes::coded(code, format!("{}. The job {job} runs as the role {extension}: GRANT it what it needs", crate::codes::words(&e))),
        ("42501", Runs::Sql(_)) if !crate::ext::owner() => crate::codes::coded("42501", format!("{}. Task {name} runs as no one's: only a task its owner made (CREATE OR REPLACE TASK {name} … from the owner's shell: `pondra`, `pondra sql`, `connect()`), on its schedule or the owner's EXECUTE TASK, runs as the owner", crate::codes::words(&e))),
        _ => e,
    });
    if let Err(e) = &out {
        eprintln!("task {name}, tick {}: {e:#}", tick.at);
        if let Some(p) = &task.with.on_failure {
            let call = format!("CALL {p}('{}', '{}')", name.replace('\'', "''"), format!("{e:#}").replace('\'', "''"));
            let req = crate::routines::Request { sql: call, ..Default::default() };
            let (said, more) = crate::routines::with_notices(CALLER.scope(caller.clone(), crate::statement::run_rows(app, req, crate::statement::How::NONE, who.clone()))).await;
            heard.extend(more.iter().map(ToString::to_string));
            if let Err(f) = said {
                heard.push(format!("on_failure {p}: {f:#}"));
            }
        }
    }
    let (status, result) = match &out {
        Ok(None) => ("skipped", None),
        Ok(Some(w)) if w.is_rows() => ("ok", w.rows.iter().find(|b| b.num_rows() > 0 && b.num_columns() > 0).and_then(|b| crate::vars::of_column(b.column(0).slice(0, 1).as_ref()).ok()).map(|v| v.sql)),
        Ok(Some(_)) => ("ok", None),
        Err(_) => ("failed", None),
    };
    let error = out.as_ref().err().map(|e| format!("{e:#}"));
    let _ = tokio::time::timeout(Duration::from_secs(60), run.ended(app, status, error, heard)).await; // (in the log before the tick is done)
    let mut done = Tick { at: tick.at, done: true, ended: crate::log::now_ms(), status: Some(status.into()), result, params: tick.params, asked: tick.asked, owner: None };
    done.owner = crate::ext::owner().then(|| signed(&app.lake, &done.what(name))).flatten(); // (the run is in its owner's scope only when it was the owner's: `as_owner`)
    // (written only while this run's own tick is still running there: a task dropped meanwhile, or made again under the
    // name, has a tick of its own, and this run's end isn't its)
    let key = tick_key(name);
    let marked = app.lake.cat.amend(&key, |old| {
        let Some(old) = old else { return Ok(None) };
        let now: Tick = serde_json::from_slice(old)?;
        Ok((now.at == tick.at && !now.done).then(|| json(&done)))
    }).await;
    if let Err(e) = marked {
        eprintln!("task {name}: tick {} ran, and couldn't be marked done ({e:#}): a new leader runs it again, with the same job", tick.at);
    }
}

/// `pondra.result('t')` in a task's SQL: what task `t` gave in the same run of the graph (NULL if
/// it gave nothing, or hasn't run in it), put in as its value.
async fn results(lake: &Lake, sql: &str, at: u64) -> String {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let (mut out, mut from) = (String::new(), 0);
    for (span, args) in crate::find::calls_of(sql, "result") {
        let [Token::SingleQuotedString(name)] = &args[..] else { continue }; // (another shape: left as written)
        let name = name.clone();
        let name = crate::ddl::local(lake, &name).unwrap_or(name);
        let tick = lake.cat.get::<Tick>(&tick_key(&name)).await.ok().flatten();
        let trusted = |t: &Tick| !crate::ext::owner() || owners(lake, t.owner.as_deref(), &t.what(&name)); // (an owner's run reads only the owner's results)
        let value = tick.filter(|t| t.at == at && t.done && trusted(t)).and_then(|t| t.result).unwrap_or_else(|| "NULL".into());
        out.push_str(&sql[from..span.start]);
        out.push_str(&format!("({value})"));
        from = span.end;
    }
    out.push_str(&sql[from..]);
    out
}

/// The tick to run now, claimed (committed before it runs), if one is due: one claimed and not
/// finished (a leader died in it, or `EXECUTE TASK` claimed it); for a scheduled task, the latest
/// that has come since the last; for one that follows others, the latest run of their graph that
/// every one of them ended well in, and it hasn't run in. A suspended task runs only when
/// `EXECUTE TASK` named it (its own tick, above); its followers wait.
async fn due(app: &App, name: &str, task: &Task, all: &[(String, Task)]) -> Result<Option<Tick>> {
    let lake = &app.lake;
    let mine = owners(lake, task.owner.as_deref(), &task.what(name)); // (the owner's task: its runs are the owner's, `Tick::as_owner`)
    let last = lake.cat.get::<Tick>(&tick_key(name)).await?;
    if let Some(t) = last.as_ref().filter(|t| !t.done) {
        return Ok(Some(t.clone())); // (again, with its job: what it wrote lands once)
    }
    let tick = match task.after.is_empty() {
        true => {
            if task.suspended {
                return Ok(None);
            }
            let after = counts_from(task).max(last.as_ref().map_or(0, |t| t.at));
            let Some(at) = latest(&every(&task.schedule)?, after, now_ms()) else { return Ok(None) };
            if let Some(t) = last.as_ref() {
                if graph_busy(lake, all, name, t.at).await? {
                    return Ok(None); // (a graph has one run at a time: this tick waits for the last one's end)
                }
            }
            let params = tokio::time::timeout(Duration::from_secs(30), crate::ext::scope(mine, values(app, task, HashMap::new(), &crate::auth::Principal::node().scope))).await.unwrap_or_default(); // (a timeout: no values, and the task's own DECLARE works them out)
            let mut tick = Tick { at, params, ..Default::default() };
            tick.owner = mine.then(|| signed(lake, &tick.what(name))).flatten();
            tick
        }
        false => {
            let mut before: Option<Tick> = None;
            let mut all = true; // (every one they ended in is the owner's: the owner's graph carries on down it, anyone else's doesn't)
            for a in &task.after {
                let Some(t) = lake.cat.get::<Tick>(&tick_key(a)).await?.filter(Tick::passed) else { return Ok(None) };
                all &= owners(lake, t.owner.as_deref(), &t.what(a));
                match &before {
                    Some(b) if b.at != t.at => return Ok(None), // (they are in different runs of the graph yet)
                    _ => before = Some(t),
                }
            }
            let Some(b) = before.filter(|b| b.at > counts_from(task) && last.as_ref().is_none_or(|l| l.at < b.at)) else { return Ok(None) };
            if task.suspended {
                return Ok(None);
            }
            let mut tick = Tick { at: b.at, params: b.params, asked: b.asked, ..Default::default() };
            tick.owner = (mine && all).then(|| signed(lake, &tick.what(name))).flatten();
            tick
        }
    };
    lake.cat.commit(vec![(tick_key(name), json(&tick))], &[]).await?;
    Ok(Some(tick))
}

/// The moment a task's ticks, or the runs of the graph it follows, count from: its making, or its last RESUME (what it missed
/// while suspended doesn't run once it is resumed).
fn counts_from(task: &Task) -> u64 { task.created_ms.max(task.resumed_ms) }

/// Whether a graph's run at tick `at` (its root's last tick) still has a task running or to come (`going`). Read only when some
/// task follows `name`; the others' ticks are read as they are kept.
async fn graph_busy(lake: &Lake, all: &[(String, Task)], name: &str, at: u64) -> Result<bool> {
    if !all.iter().any(|(_, t)| t.after.iter().any(|a| a == name)) {
        return Ok(false);
    }
    let mut ticks = HashMap::new();
    for (n, _) in all {
        if let Some(t) = lake.cat.get::<Tick>(&tick_key(n)).await? {
            ticks.insert(n.clone(), t);
        }
    }
    Ok(going(at, all, &ticks))
}

/// Whether a graph's run at tick `at` has a task still running in it, or to come: a follower whose tick is `at` and not done, or
/// whose last tick is before `at` (or none), that isn't suspended, was made before `at`, and whose every task after it has
/// passed at `at` or is running or to come (what `due` starts a follower by). Only a failed task settles those after it.
fn going(at: u64, tasks: &[(String, Task)], ticks: &HashMap<String, Tick>) -> bool {
    let running = |n: &str| ticks.get(n).is_some_and(|t| t.at == at && !t.done);
    let passed = |n: &str| ticks.get(n).is_some_and(|t| t.at == at && t.passed());
    let mut to_come: HashSet<&str> = HashSet::new();
    loop {
        let mut grew = false;
        for (n, t) in tasks {
            let (name, last_before) = (n.as_str(), ticks.get(n).is_none_or(|l| l.at < at));
            if t.after.is_empty() || to_come.contains(name) || running(name) || !last_before || t.suspended || counts_from(t) >= at {
                continue;
            }
            if t.after.iter().all(|a| passed(a.as_str()) || running(a.as_str()) || to_come.contains(a.as_str())) {
                to_come.insert(name);
                grew = true;
            }
        }
        if !grew {
            break;
        }
    }
    tasks.iter().any(|(n, _)| running(n.as_str()) || to_come.contains(n.as_str()))
}

/// How often: every so many seconds (aligned to the epoch), or a cron expression in a time zone.
pub enum Every {
    Seconds(u64),
    Cron(Box<Cron>, chrono_tz::Tz),
}

/// `'5 minutes'`, `'every 30 seconds'`, `'1 HOUR'` (Snowflake's `'5 MINUTE'`), or `'cron 0 2 * *
/// * UTC'` (also `'USING CRON …'`, or the five fields alone), its time zone UTC unless named.
pub fn every(text: &str) -> Result<Every> {
    let t = text.trim().to_lowercase();
    let t = t.strip_prefix("using ").unwrap_or(&t);
    let t = t.strip_prefix("every ").unwrap_or(t);
    let fields: Vec<&str> = t.strip_prefix("cron ").unwrap_or(t).split_whitespace().collect();
    if t.starts_with("cron ") || (fields.len() >= 5 && fields[0].chars().all(|c| c.is_ascii_digit() || "*/,-".contains(c))) {
        ensure!((5..=6).contains(&fields.len()), crate::codes::coded("22023", "cron: five fields (minute hour day month weekday) and a time zone"));
        let tz = match fields.get(5) {
            Some(z) => text.split_whitespace().last().unwrap_or(z).parse::<chrono_tz::Tz>().map_err(|e| crate::codes::coded("22023", format!("cron: time zone {z}: {e} (a time zone such as 'UTC' or 'Europe/Berlin')")))?,
            None => chrono_tz::UTC,
        };
        return Ok(Every::Cron(Box::new(Cron::parse(&fields[..5])?), tz));
    }
    let n: String = t.chars().take_while(|c| c.is_ascii_digit()).collect();
    let unit = t[n.len()..].trim();
    let n: u64 = if n.is_empty() { 1 } else { n.parse()? };
    let secs = match unit.trim_end_matches('s') {
        "second" | "sec" | "" => 1,
        "minute" | "min" | "m" => 60,
        "hour" | "h" => 3600,
        "day" | "d" => 86400,
        u => bail!(crate::codes::coded("22023", format!("a schedule is '5 minutes', '30 seconds', '1 hour' or 'cron 0 2 * * * UTC', not {u:?}"))),
    };
    // (at most a hundred years: the scheduler counts in milliseconds, and an interval that wrapped
    // around to 0 divided by zero in the leader's own loop, which stops the node)
    let secs = n.checked_mul(secs).filter(|s| (1..=100 * 365 * 86400).contains(s));
    Ok(Every::Seconds(secs.with_context(|| format!("a schedule's interval is from a second to a hundred years, not {text:?}"))?))
}

/// A cron expression's five fields, as the minutes, hours, days, months and weekdays it takes.
pub struct Cron {
    minutes: u64,
    hours: u32,
    days: u32,
    months: u16,
    weekdays: u8,
    any_day: bool,
    any_weekday: bool,
}

impl Cron {
    fn parse(f: &[&str]) -> Result<Cron> {
        const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
        const DAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
        let (days, any_day) = field(f[2], 1, 31, &[])?;
        let (weekdays, any_weekday) = field(f[4], 0, 7, &DAYS)?;
        let weekdays = (weekdays | (weekdays >> 7)) & 0x7f; // (7 is Sunday too)
        Ok(Cron { minutes: field(f[0], 0, 59, &[])?.0, hours: field(f[1], 0, 23, &[])?.0 as u32, days: days as u32, months: (field(f[3], 1, 12, &MONTHS)?.0) as u16, weekdays: weekdays as u8, any_day, any_weekday })
    }

    fn day(&self, d: &chrono::DateTime<chrono_tz::Tz>) -> bool {
        let (dom, dow) = (self.days >> d.day() & 1 == 1, self.weekdays >> d.weekday().num_days_from_sunday() & 1 == 1);
        self.months >> d.month() & 1 == 1 && match (self.any_day, self.any_weekday) {
            (false, false) => dom || dow, // (cron's rule: either, when both are given)
            _ => dom && dow,
        }
    }
}

/// One field: `*`, `5`, `1-5`, `*/15`, `1-30/2`, `mon,wed` … as a bit per value it takes; and
/// whether it is `*`.
fn field(text: &str, lo: u64, hi: u64, names: &[&str]) -> Result<(u64, bool)> {
    let value = |v: &str| -> Result<u64> {
        let v = match names.iter().position(|n| *n == v) {
            Some(i) => i as u64 + if names.len() == 12 { 1 } else { 0 },
            None => v.parse().with_context(|| format!("cron: {v:?} in {text:?}"))?,
        };
        ensure!((lo..=hi).contains(&v), crate::codes::coded("22023", format!("cron: {v} is outside {lo}-{hi} in {text:?}")));
        Ok(v)
    };
    let mut bits = 0u64;
    for part in text.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((r, s)) => (r, s.parse::<u64>().ok().filter(|s| *s > 0).with_context(|| format!("cron: step {s:?}"))?),
            None => (part, 1),
        };
        let (a, b) = match range {
            "*" => (lo, hi),
            r => match r.split_once('-') {
                Some((a, b)) => (value(a)?, value(b)?),
                None if step > 1 => (value(r)?, hi),
                None => (value(r)?, value(r)?),
            },
        };
        for v in (a..=b).step_by(step as usize) {
            bits |= 1 << v;
        }
    }
    Ok((bits, text == "*"))
}

/// The first tick after `t` (ms).
pub fn next_after(e: &Every, t: u64) -> u64 {
    match e {
        Every::Seconds(s) => (t / (s * 1000) + 1) * s * 1000,
        Every::Cron(c, tz) => {
            let mut at = (t / 60_000 + 1) * 60_000;
            for _ in 0..10_000 { // (a day a turn when the day isn't one: 25 years; February 29th's gap is 8)
                let local = tz.timestamp_millis_opt(at as i64).single().expect("a moment is one local time");
                let (h, m) = (local.hour() as u64, local.minute() as u64);
                at = if !c.day(&local) {
                    next_day(tz, at)
                } else if c.hours >> h & 1 == 0 {
                    at + (60 - m) * 60_000
                } else if c.minutes >> m & 1 == 0 {
                    at + 60_000
                } else {
                    return at;
                };
            }
            u64::MAX // (never: February 30th)
        }
    }
}

/// The first moment of the local day after the one `at` (ms) is in: its midnight, or where midnight doesn't exist (a zone
/// that moves its clocks at midnight), the first moment after the gap. A day is not 24 h long: a day of the clocks' change
/// is 23 or 25 hours, and a jump of 24 h from its start would miss the next midnight.
fn next_day(tz: &chrono_tz::Tz, at: u64) -> u64 {
    let local = tz.timestamp_millis_opt(at as i64).single().expect("a moment is one local time");
    let mut naive = local.date_naive().succ_opt().expect("a day after").and_hms_opt(0, 0, 0).expect("midnight");
    loop {
        match tz.from_local_datetime(&naive).earliest() {
            Some(t) => return t.timestamp_millis() as u64,
            None => naive += chrono::Duration::hours(1),
        }
    }
}

/// The latest tick in (after, now], if any.
pub(crate) fn latest(e: &Every, after: u64, now: u64) -> Option<u64> {
    if let Every::Seconds(s) = e {
        let t = now / (s * 1000) * s * 1000;
        return (t > after).then_some(t);
    }
    let from = after.max(now.saturating_sub(86_400_000)); // (the last day's ticks; before that only if none came in it)
    let mut t = next_after(e, from);
    if t > now {
        if from == after {
            return None;
        }
        t = next_after(e, after);
        if t > now {
            return None;
        }
    }
    loop {
        let n = next_after(e, t);
        if n > now {
            return Some(t);
        }
        t = n;
    }
}

// ---------------------------------------------------------------- as tables

/// Does `sql` read one of these tables? (A list, `pondra.kinds` or `pondra.settings`, is `crate::lists::mentioned`'s.)
pub fn mentioned(sql: &str) -> bool {
    let s = sql.to_lowercase();
    ["pondra.runs", "pondra.routines", "pondra.tasks", "pondra.tables", "pondra.users", "pondra.grants", "pondra.shares", "pondra.recipients", "pondra.audit", "pondra.history", "pondra.loads", "pondra.learned", "pondra.flows", "pondra.checks", "pondra.expectations", "pondra.rejects", "pondra.variables", "pondra.dropped", "pondra.objects", "pondra.parts", "pondra.tags", "pondra.depends", "pondra.databases", "pondra.applies", "pondra.plans"].iter().any(|t| s.contains(t))
}

/// `pondra.routines`, `pondra.tasks`, `pondra.tables` and `pondra.dropped`, as they are now. `sql`: the statement that reads
/// them (the databases dropped beside this one and the lake's deleted files are listed only for one that names
/// `pondra.dropped`: finding them lists their folder and the files' notes).
pub async fn tables(lake: &Lake, scope: &crate::rights::Scope, sql: &str) -> Result<Vec<(&'static str, Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::datasource::MemTable;
    let all = crate::routines::listed(lake).await?;
    let mut names: Vec<&String> = all.keys().collect();
    names.sort();
    let r = |f: &dyn Fn(&str, &Routine) -> Option<String>| Arc::new(names.iter().map(|n| f(n, &all[*n])).collect::<StringArray>()) as ArrayRef;
    let kind = |r: &Routine| match (r.kind, r.what()) {
        (Kind::Procedure, _) => "procedure",
        (Kind::Table, _) => "table function",
        (_, "macro") => "macro",
        _ => "function",
    };
    let arguments = |r: &Routine| r.params.iter().map(|p| [p.named(), p.ty.as_deref(), p.default.as_ref().map(|_| "DEFAULT"), p.default.as_deref()].into_iter().flatten().collect::<Vec<_>>().join(" ")).collect::<Vec<_>>().join(", ");
    let routines = RecordBatch::try_from_iter(vec![
        ("name", r(&|n, _| Some(n.to_string()))),
        ("kind", r(&|_, r| Some(kind(r).to_string()))),
        ("language", r(&|_, r| Some(if r.language.is_empty() { "sql".into() } else { r.language.clone() }))),
        ("arguments", r(&|_, r| Some(arguments(r)))),
        ("returns", r(&|_, r| r.returns.clone())),
        ("volatility", r(&|_, r| (r.kind != Kind::Procedure).then(|| r.with.volatility.clone().unwrap_or_else(|| if r.python() { "volatile" } else { "as its body" }.into())))),
        ("options", r(&|_, r| Some(serde_json::to_string(&r.with).unwrap_or_default()).filter(|o| o != "{}"))),
        ("body", r(&|_, r| scope.shows_code().then(|| r.body.clone()))), // (a routine's code: S27)
    ])?;
    let all = tasks(lake).await?;
    let mut ticks = vec![];
    for (name, _) in all.iter() {
        ticks.push(lake.cat.get::<Tick>(&tick_key(name)).await?);
    }
    let t = |f: &dyn Fn(usize, &(String, Task)) -> Option<String>| Arc::new(all.iter().enumerate().map(|(i, x)| f(i, x)).collect::<StringArray>()) as ArrayRef;
    let at = |f: &dyn Fn(usize, &Task) -> Option<u64>| Arc::new(all.iter().enumerate().map(|(i, (_, x))| f(i, x).map(|ms| ms as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    let next = |i: usize, x: &Task| every(&x.schedule).ok().filter(|_| x.after.is_empty() && !x.suspended).map(|e| next_after(&e, counts_from(x).max(ticks[i].as_ref().map_or(0, |t| t.at)).max(now_ms().saturating_sub(1))));
    let tasks = RecordBatch::try_from_iter(vec![
        ("name", t(&|_, (n, _)| Some(n.clone()))),
        ("schedule", t(&|_, (_, x)| Some(x.schedule.clone()).filter(|s| !s.is_empty()))),
        ("after", t(&|_, (_, x)| Some(x.after.join(", ")).filter(|s| !s.is_empty()))),
        ("when", t(&|_, (_, x)| x.when.clone())),
        ("statement", t(&|_, (_, x)| scope.shows_code().then(|| x.sql.clone()))), // (a task's statement: S27)
        ("options", t(&|_, (_, x)| (!x.with.plain()).then(|| serde_json::to_string(&x.with).unwrap_or_default()))),
        ("state", t(&|_, (_, x)| Some(if x.suspended { "suspended" } else { "started" }.into()))),
        ("last_tick", at(&|i, _| ticks[i].as_ref().map(|t| t.at))),
        ("last_status", t(&|i, _| ticks[i].as_ref().map(|t| if t.done { t.status.clone().unwrap_or_else(|| "ok".into()) } else { "running".into() }))),
        ("last_result", t(&|i, _| ticks[i].as_ref().and_then(|t| t.result.as_deref().and_then(shown_result)))),
        ("next_tick", at(&|i, x| next(i, x))),
    ])?;
    let mem = |b: RecordBatch| -> Result<Arc<dyn datafusion::catalog::TableProvider>> { Ok(Arc::new(MemTable::try_new(b.schema(), vec![vec![b]])?)) };
    // (every table and view, of what kind: `information_schema.tables` knows only BASE TABLE and VIEW;
    // rows and bytes in its files, so rows still in the log count once written out)
    // (made for a statement that may read it, as `pondra.dropped`'s folders are: listing every table's record is the most a
    // read of another system table, `pondra.parts` say, would pay for one it doesn't read)
    let all = match sql.to_lowercase().contains("tables") {
        true => crate::ddl::listed_for(lake, scope).await?, // (a user's: what it may read)
        false => vec![],
    };
    let l = |f: &dyn Fn(&crate::ddl::Listed) -> Option<String>| Arc::new(all.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let n = |f: &dyn Fn(&TableMeta) -> u64| Arc::new(all.iter().map(|o| o.meta.as_ref().map(|m| f(m) as i64)).collect::<Int64Array>()) as ArrayRef;
    let sealed = |m: &TableMeta| m.sealed.clone().unwrap_or_default();
    let listed = RecordBatch::try_from_iter(vec![
        ("lake", l(&|o| Some(o.lake.clone()))),
        ("schema", l(&|o| Some(o.schema.clone()))),
        ("name", l(&|o| Some(o.name.clone()))),
        ("kind", l(&|o| Some(o.kind.to_string()))),
        ("rows_in_files", n(&|m| m.files.iter().map(|f| f.rows).sum::<u64>() + sealed(m).rows)),
        ("bytes_in_files", n(&|m| m.files.iter().map(|f| f.bytes).sum::<u64>() + sealed(m).bytes)),
        ("key", l(&|o| o.meta.as_ref().filter(|m| !m.key.is_empty()).map(|m| m.key.join(", ")))),
        ("definition", l(&|o| o.sql.clone())),
    ])?;
    // (what UNDROP can still bring back: dropped tables (ADR-043), dropped definitions (`undrop.rs`) and deleted files, each
    // with the statement that does it. A relation is listed to whoever may read one of its name; anything else to the whole.)
    struct Gone {
        name: String,
        kind: String,
        at_ms: u64,
        until: u64,
        rows: Option<u64>,
        bytes: Option<u64>,
        by: String,
    }
    let mut gone: Vec<Gone> = crate::ddl::dropped(lake).await?.into_iter().filter(|(_, d)| !d.given).map(|(name, d)| Gone {
        rows: d.meta.kept_by().is_none().then(|| d.meta.files.iter().map(|f| f.rows).sum::<u64>() + d.meta.sealed.as_ref().map_or(0, |s| s.rows)), // (an own table's: its format's, unknown here)
        bytes: d.meta.kept_by().is_none().then(|| d.meta.files.iter().map(|f| f.bytes).sum::<u64>() + d.meta.sealed.as_ref().map_or(0, |s| s.bytes)),
        kind: "table".into(), at_ms: d.at_ms, until: d.at_ms + d.keep_ms, by: d.by, name,
    }).collect();
    // (a database's own record keeps only its attachment here: its folder's mark is what lists it, `undrop::LAKE_MARK`)
    let kept = crate::undrop::all(lake).await?;
    gone.extend(kept.iter().filter(|(_, k)| k.kind != "database").map(|(name, k)| Gone { kind: k.kind.clone(), at_ms: k.at_ms, until: k.until(), rows: None, bytes: None, by: k.by.clone(), name: name.clone() }));
    if sql.to_lowercase().contains("pondra.dropped") {
        let beside = crate::undrop::lakes_kept(&crate::ddl::folder_of(&lake.url), Some(&lake.node.reaches)).await.unwrap_or_default(); // (a folder that won't list: none)
        // (a kept database is named by its database record's attachment, which says its folder: a branch's folder is
        // `{here}_{name}`, and UNDROP DATABASE takes the name; a folder none names is listed as it is)
        let named = |dir: &str| kept.iter().filter(|(_, k)| k.kind == "database").find(|(n, k)| k.records.iter().any(|(key, a)| *key == crate::ddl::attachment_key(n) && a["dir"].as_str() == Some(dir))).map(|(n, _)| n.clone());
        gone.extend(beside.into_iter().map(|(folder, dir, k)| Gone { kind: "database".into(), at_ms: k.at_ms, until: k.until(), rows: None, bytes: None, by: k.by, name: named(&dir).unwrap_or(folder) }));
        // (deleted files a version of which is kept (`files::deleted`): a file has no rows, and its bytes are its newest version's)
        gone.extend(crate::files::deleted(lake).await?.into_iter().map(|f| Gone { kind: "file".into(), at_ms: f.at_ms, until: f.kept_until(), rows: None, bytes: Some(f.bytes), by: f.by, name: f.path }));
    }
    let relation = |kind: &str| crate::objects::kind(kind).is_some_and(|k| k.family == "relation");
    gone.retain(|g| scope.sees(if relation(&g.kind) { crate::rights::Object::Table(&g.name) } else { crate::rights::Object::Lake }));
    let g = |f: &dyn Fn(&Gone) -> Option<u64>| Arc::new(gone.iter().map(|d| f(d).map(|n| n as i64)).collect::<Int64Array>()) as ArrayRef;
    let when = |f: &dyn Fn(&Gone) -> u64| Arc::new(gone.iter().map(|d| Some(f(d) as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    let text = |f: &dyn Fn(&Gone) -> Option<String>| Arc::new(gone.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let dropped = RecordBatch::try_from_iter(vec![
        ("name", text(&|d| Some(d.name.clone()))),
        ("dropped_at", when(&|d| d.at_ms)),
        ("kept_until", when(&|d| d.until)),
        ("rows_in_files", g(&|d| d.rows)),
        ("bytes_in_files", g(&|d| d.bytes)),
        ("kind", text(&|d| Some(d.kind.clone()))),
        ("dropped_by", text(&|d| Some(d.by.clone()).filter(|b| !b.is_empty()))),
        ("undrop", text(&|d| Some(crate::undrop::statement(&d.kind, &d.name)))),
    ])?;
    Ok(vec![("routines", mem(routines)?), ("tasks", mem(tasks)?), ("tables", mem(listed)?), ("dropped", mem(dropped)?), ("databases", mem(crate::branch::databases(lake, scope).await?)?), ("applies", mem(crate::applies::table(lake).await?)?), ("plans", mem(crate::applies::plans(lake, scope).await?)?)])
}

/// `pondra.runs` as `scope` reads it (12-10 audit M4): a whole scope, every row. Else a view's runs (`view.…`) only where it
/// sees the view, by its id (each such row's job is `{what}:{id}`, `views::job_id`: a view dropped and another made under
/// its name shows the new one's runs alone, 12-11 audit L2), and a streaming task's (`stream_task`) only where it sees the
/// table the task writes, as `pondra.tables` lists only what it may read, and of those only rows started at a commit past
/// its making (`tasks::Task::made`: a task dropped and another made under its name shows the new one's alone, 12-12 audit
/// L6; a folded row whose first commit is the old one's hides whole, though it holds the new one's too: never more than
/// it may see); a call's and a scheduled task's rows as before. A run log from before step 11 has no `kind` and holds no view's or
/// streaming task's rows: read as it is.
pub(crate) async fn visible(lake: &Lake, ctx: &datafusion::prelude::SessionContext, table: Arc<dyn datafusion::catalog::TableProvider>, scope: &crate::rights::Scope) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    use datafusion::prelude::{col, lit};
    use crate::rights::Object;
    if scope.whole() || table.schema().field_with_name("kind").is_err() {
        return Ok(table);
    }
    use datafusion::functions::unicode::expr_fn::{strpos, substr};
    let (mut views, mut tasks, mut since): (Vec<datafusion::prelude::Expr>, Vec<datafusion::prelude::Expr>, Vec<datafusion::prelude::Expr>) = (vec![], vec![], vec![]);
    for (name, v) in crate::views::VIEWS.all(&lake.cat).await? {
        if scope.sees(Object::Table(&name)) {
            views.push(lit(crate::views::job_id(&name, &v).to_string()));
        }
    }
    // (the commit a streaming task's run started at: `commit {n}`, or a folded minute's first, `commits {first}..{last}`, as
    // `Fold::close` writes them)
    use datafusion::prelude::{split_part, try_cast};
    let first = || try_cast(split_part(split_part(col("started_by"), lit(" "), lit(2)), lit(".."), lit(1)), datafusion::arrow::datatypes::DataType::Int64);
    for (name, task) in crate::tasks::STREAMS.all(&lake.cat).await? {
        if scope.sees(Object::Table(&task.target)) {
            match task.made {
                None => tasks.push(lit(name)),
                Some(made) => since.push(col("routine").eq(lit(name)).and(first().gt(lit(i64::try_from(made)?)))),
            }
        }
    }
    let mut shown = col("kind").is_null().or(col("kind").in_list(vec![lit("call"), lit("task")], false));
    if !views.is_empty() {
        let id = substr(col("job"), strpos(col("job"), lit(":")) + lit(1)); // (`{what}:{id}`: what follows the first colon)
        shown = shown.or(col("kind").like(lit("view.%")).and(id.in_list(views, false)));
    }
    if !tasks.is_empty() {
        shown = shown.or(col("kind").not_like(lit("view.%")).and(col("routine").in_list(tasks, false)));
    }
    for s in since {
        shown = shown.or(col("kind").not_like(lit("view.%")).and(s));
    }
    Ok(ctx.read_table(table)?.filter(shown)?.into_view())
}

/// `pondra.runs` before any run: no rows, its columns.
pub fn no_runs() -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    let schema = crate::query::read_schema(&columns().into_iter().filter(|(c, _)| c != "_deleted").collect::<Vec<_>>())?;
    Ok(Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![]])?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folded_minute_keeps_its_last_runs_why() {
        let run = |at: u64, why: Option<&str>| Line {
            id: new_id(), routine: "v".into(), caller: "view.rerun".into(), node: "n".into(), job: Some("rerun:v".into()), args: "{}".into(),
            started: at, ended: Some(at + 5), status: "ok", notices: None, error: None, kind: Some("view.rerun".into()),
            started_by: Some("commit 1".into()), attempt: None, parent: None, why: why.map(String::from), peak_memory: None,
        };
        let mut fold = Fold::new(run(120_000, Some("first")), Did::Ran);
        fold.add(run(120_100, Some("last")), Did::Ran);
        assert_eq!(fold.close().why.as_deref(), Some("last"), "the fold's row says its last run's why");
        let mut fold = Fold::new(run(120_000, Some("first")), Did::Ran);
        fold.add(run(120_100, None), Did::Ran);
        assert_eq!(fold.close().why.as_deref(), Some("first"), "a run with no why keeps the one before");
    }

    #[test]
    fn the_fold_of_a_minute_closes_once_past_it() {
        let run = |at: u64, by: &str| Line {
            id: new_id(), routine: "v".into(), caller: "view.rerun".into(), node: "n".into(), job: Some("rerun:v".into()), args: "{}".into(),
            started: at, ended: Some(at + 5), status: "ok", notices: None, error: None, kind: Some("view.rerun".into()),
            started_by: Some(by.into()), attempt: None, parent: None, why: None, peak_memory: Some(at as i64 % 1000 + 1),
        };
        let (mut folds, mut lines, mut dones) = (HashMap::new(), vec![], vec![]);
        let base = 120_000; // (the minute from 120 s to 180 s)
        for (at, by, did) in [(base, "commit 1", Did::Wrote(2)), (base + 100, "commit 2", Did::Ran), (base + 200, "commit 3", Did::Wrote(3))] {
            take(&mut folds, &mut lines, &mut dones, (run(at, by), None, Some(did)));
        }
        assert!(lines.is_empty() && folds.len() == 1, "ok runs of a commit wait in their fold");
        assert!(close(&mut folds, 180_999).is_empty(), "the minute is not over until a second after it");
        let closed = close(&mut folds, 181_000);
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].notices.as_deref(), Some("3 runs, 5 rows written"));
        assert_eq!(closed[0].started_by.as_deref(), Some("commits 1..3"));
        assert_eq!(closed[0].peak_memory, Some(201), "a fold's peak is the most of its runs'");
        assert!(close(&mut folds, u64::MAX).is_empty(), "closed once");
        let mut out = vec![];
        take(&mut folds, &mut out, &mut dones, (run(base, "commit 1"), None, Some(Did::Ran)));
        take(&mut folds, &mut out, &mut dones, (run(base + 60_000, "commit 9"), None, Some(Did::Wrote(1))));
        assert_eq!(out.len(), 1, "a run of another minute closes the open fold first");
        assert_eq!(out[0].notices.as_deref(), None, "a fold of one run that wrote nothing says nothing");
    }

    /// A task's statement in quotes is the statement inside them, as a procedure's body is; nothing comes after it.
    #[test]
    fn a_tasks_statement_may_be_in_quotes() {
        let of = |sql: &str| {
            let mut p = Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(sql).unwrap();
            p.parse_keywords(&[Keyword::CREATE, Keyword::TASK]);
            task(&mut p, sql).map(|(_, t)| t.sql).map_err(|e| e.to_string())
        };
        for (body, inside) in [
            ("SELECT 'a;b';", "SELECT 'a;b'"),
            ("$$ SELECT 'a'; $$;", "SELECT 'a'"),
            ("$job$BEGIN\n  SELECT 1;\nEND$job$", "BEGIN\n  SELECT 1;\nEND"),
            ("'INSERT INTO t VALUES (''é'')'", "INSERT INTO t VALUES ('é')"),
        ] {
            assert_eq!(of(&format!("CREATE TASK t SCHEDULE '1 hour' AS {body}")).as_deref(), Ok(inside), "{body}");
        }
        assert!(of("CREATE TASK t SCHEDULE '1 hour' AS $$SELECT 1$$ + 1").unwrap_err().contains("nothing comes after a statement in quotes"));
        assert!(of("CREATE TASK t SCHEDULE '1 hour' AS $$ $$").unwrap_err().contains("AS statement is missing"));
    }

    #[test]
    fn pipeline_heads_are_refused_by_name() {
        // (a task's head as `routines` reads it: CREATE TASK taken, then the name and what follows)
        let head = |sql: &str| {
            let mut p = Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(sql).unwrap();
            let _ = p.parse_keywords(&[Keyword::CREATE, Keyword::TASK]);
            task(&mut p, sql).map(|_| ()).map_err(|e| e.to_string())
        };
        assert!(head("CREATE TASK t AFTER a AS SELECT 1").is_ok());
        assert!(head("CREATE TASK t SCHEDULE '1 hour' AS SELECT 1").is_ok());
        for sql in [
            "CREATE TASK t ON FAILURE AS SELECT 1",
            "CREATE TASK t ON FAILURE OF a AS SELECT 1",
            "CREATE TASK t ALWAYS AS SELECT 1",
            "CREATE TASK t AFTER a ON FAILURE AS SELECT 1",
            "CREATE TASK t AFTER a, b ALWAYS AS SELECT 1",
            "CREATE TASK t AFTER a FAILED AS SELECT 1",
            "CREATE TASK t AFTER a, b FAILED AS SELECT 1",
            "CREATE TASK t AFTER ANY FAILED AS SELECT 1",
            "CREATE TASK t AFTER ALL ALWAYS AS SELECT 1",
        ] {
            assert_eq!(head(sql).unwrap_err(), crate::kept::ON_FAILURE, "{sql}");
        }
        assert_eq!(head("CREATE TASK t ON FILES 'landing/' AS SELECT 1").unwrap_err(), crate::kept::ON_FILES);
        assert_eq!(head("CREATE TASK t AFTER a ON FILES 'landing/' AS SELECT 1").unwrap_err(), crate::kept::ON_FILES);
        assert!(head("CREATE TASK t AS SELECT 1").unwrap_err().contains("SCHEDULE '…' or AFTER task is missing"));
        // (Snowflake's SCHEDULE = '…' and WAREHOUSE: said with what Pondra's are, as the one refusal, coded 42601)
        assert!(head("CREATE TASK t WAREHOUSE = w SCHEDULE = '60 MINUTE' AS SELECT 1").unwrap_err().contains("SCHEDULE takes no `=`"));
        assert!(head("CREATE TASK t WAREHOUSE = w AS SELECT 1").unwrap_err().contains("a WAREHOUSE isn't Pondra's"));
        assert_eq!(head("CREATE TASK t ON CHANGE OF sales.orders AS SELECT 1").unwrap_err(), crate::kept::ON_FILES);
    }

    #[test]
    fn execute_task() {
        assert_eq!(execute_of("EXECUTE TASK nightly"), Some(("nightly".into(), vec![])));
        assert_eq!(execute_of("execute task etl.nightly (day => DATE '2026-09-01', n = 2);"), Some(("etl.nightly".into(), vec![("day".into(), "DATE '2026-09-01'".into()), ("n".into(), "2".into())])));
        assert_eq!(execute_of("EXECUTE q(1)"), None); // (a prepared statement's)
        assert_eq!(execute_of("EXECUTE TASK t; SELECT 1"), None);
    }

    #[test]
    fn options() {
        let opts = |sql: &str| task_options(&mut Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(sql).unwrap());
        let o = opts("(retries = 2, retry_delay = '1 minute', timeout = 90, on_failure = notify)").unwrap();
        assert_eq!((o.retries, o.retry_delay, o.timeout, o.on_failure.as_deref()), (2, Some(60), Some(90), Some("notify")));
        assert!(opts("(tries = 2)").unwrap_err().to_string().contains("retries, retry_delay"));
        assert!(opts("(timeout = 'cron 0 2 * * *')").unwrap_err().to_string().contains("how long"));
        // (the options a branch or a pipeline would need, kept free: refused until they are built)
        for k in ["run_as = admin", "overlap = skip", "every = '1 hour'", "late_after = '1 hour'", "on_late = notify", "packages = 'pandas'"] {
            assert!(opts(&format!("({k})")).unwrap_err().to_string().contains("retries, retry_delay"), "{k}");
        }
    }

    #[test]
    fn schedules() {
        let secs = |t: &str| match every(t) { Ok(Every::Seconds(s)) => Ok(s), Ok(_) => Err("a cron".to_string()), Err(e) => Err(e.to_string()) };
        assert_eq!(secs("5 minutes"), Ok(300));
        assert_eq!(secs("every 30 seconds"), Ok(30));
        // (4611686018427387904 minutes wrapped around to 0 seconds: the leader's loop divided by it)
        for t in ["4611686018427387904 minutes", "0 seconds", "200000000 days", "18446744073709551615 hours"] {
            assert!(secs(t).unwrap_err().contains("a hundred years"), "{t}");
        }
        let never = every("cron 0 0 30 2 * UTC").unwrap();
        assert_eq!(next_after(&never, 0), u64::MAX);
        let leap = every("cron 0 0 29 2 *").unwrap(); // (from 2097: 2100 is no leap year, so 2104)
        assert_eq!(next_after(&leap, 4_013_000_000_000), 4_233_686_400_000);
        assert_eq!(latest(&never, 0, 4_000_000_000_000), None);
        // (the schedule text refuses what it doesn't know: room for event triggers, kept free)
        assert!(every("on files drop/").is_err());
        assert!(every("on change raw.orders").is_err());
    }

    /// A task without a fence is kept, and signed, as it was before there was one; its fence is part of what its owner signs.
    #[test]
    fn a_tasks_fence_is_kept_and_signed() {
        let plain = Task { schedule: "1 hour".into(), sql: "SELECT 1".into(), created_ms: 100, ..Default::default() };
        assert_eq!(plain.what("s.k"), "task\x1fs.k\x1f{\"schedule\":\"1 hour\",\"sql\":\"SELECT 1\",\"created_ms\":100}");
        let fence = crate::protect::Fence { project: "sales".into(), schemas: vec!["sales".into()], ..Default::default() };
        let fenced = Task { fence: Some(fence.clone()), ..plain.clone() };
        assert_ne!(fenced.what("s.k"), plain.what("s.k"));
        assert_eq!(serde_json::from_slice::<Task>(&json(&fenced)).unwrap(), fenced);
        let node = crate::auth::Principal::node().scope;
        assert_eq!((fenced.held(&node).fence(), plain.held(&node).fence()), (Some(&fence), None));
    }

    /// The first tick of each year 2024-2030, in three zones: a day of the clocks' change (29 March, Berlin and New York) and
    /// Havana, whose clocks change at midnight. Then a daily `0 0` cron against a count minute by minute, over each year.
    #[test]
    fn cron_follows_the_clocks_across_a_day_of_23_or_25_hours() {
        let ms = |t: &str| chrono::DateTime::parse_from_rfc3339(t).expect("a time").timestamp_millis() as u64;
        let zones = ["Europe/Berlin", "America/New_York", "America/Havana"];
        for zone in zones {
            let tz: chrono_tz::Tz = zone.parse().expect("a zone");
            for y in 2024..=2030 {
                let start = ms(&format!("{y}-01-01T00:00:00Z"));
                let end = ms(&format!("{}-01-01T00:00:00Z", y + 1));
                // (29 March's midnight, asked from the first of the year: the day before it is 28th's, 23 hours or 24)
                let march = every(&format!("cron 0 0 29 3 * {zone}")).expect("a cron");
                let want = tz.with_ymd_and_hms(y, 3, 29, 0, 0, 0).earliest().expect("29 March has a midnight").timestamp_millis() as u64;
                assert_eq!(next_after(&march, start), want, "{zone} {y}");
                // (a daily `0 0`: every midnight that is, found by the cron, and by a minute-by-minute count)
                let daily = every(&format!("cron 0 0 * * * {zone}")).expect("a cron");
                let (mut ticks, mut t) = (vec![], start - 60_000);
                loop {
                    t = next_after(&daily, t);
                    if t >= end {
                        break;
                    }
                    ticks.push(t);
                }
                let counted: Vec<u64> = (start..end).step_by(60_000).filter(|m| {
                    let local = tz.timestamp_millis_opt(*m as i64).single().expect("a moment is one local time");
                    local.hour() == 0 && local.minute() == 0
                }).collect();
                assert_eq!(ticks, counted, "{zone} {y}");
            }
        }
    }

    #[test]
    fn a_resumed_task_counts_its_ticks_from_the_resume() {
        let task = Task { created_ms: 100, ..Default::default() };
        assert_eq!(counts_from(&task), 100, "never held still: from its making");
        let resumed = Task { created_ms: 100, resumed_ms: 5_500, ..Default::default() };
        let every = every("1 second").unwrap();
        assert_eq!(latest(&every, counts_from(&resumed), 5_900), None, "a tick from before the RESUME doesn't run at once");
        assert_eq!(latest(&every, counts_from(&resumed), 6_100), Some(6_000), "the next one does");
    }

    #[test]
    fn a_graph_runs_one_run_at_a_time() {
        let task = |after: &[&str], created_ms: u64, suspended: bool| Task { schedule: String::new(), sql: "SELECT 1".into(), after: after.iter().map(|a| a.to_string()).collect(), created_ms, suspended, ..Default::default() };
        let tick = |at: u64, done: bool, status: &str| Tick { at, done, status: Some(status.into()), ..Default::default() };
        // (a diamond: r, then a and b, then c after both; r's tick 10 is done and ok)
        let tasks = |c_suspended: bool, c_created: u64| vec![
            ("r".to_string(), task(&[], 0, false)), ("a".to_string(), task(&["r"], 0, false)),
            ("b".to_string(), task(&["r"], 0, false)), ("c".to_string(), task(&["a", "b"], c_created, c_suspended)),
        ];
        let ticks = |a: Option<Tick>, b: Option<Tick>, c: Option<Tick>| {
            let mut m = HashMap::from([("r".to_string(), tick(10, true, "ok"))]);
            for (n, t) in [("a", a), ("b", b), ("c", c)] {
                if let Some(t) = t {
                    m.insert(n.to_string(), t);
                }
            }
            m
        };
        let ok = || Some(tick(10, true, "ok"));
        assert!(going(10, &tasks(false, 0), &ticks(Some(tick(10, false, "running")), ok(), None)), "a slow branch: c is to come");
        assert!(!going(10, &tasks(false, 0), &ticks(ok(), Some(tick(10, true, "failed")), None)), "a failed branch settles c");
        assert!(!going(10, &tasks(true, 0), &ticks(ok(), ok(), None)), "a suspended follower doesn't run");
        assert!(!going(10, &tasks(false, 10), &ticks(ok(), ok(), None)), "a follower made at the tick doesn't run in it");
        assert!(going(10, &tasks(false, 0), &ticks(ok(), ok(), None)), "both branches passed: c is to come");
        let mut resumed = tasks(false, 0);
        resumed[3].1.resumed_ms = 11;
        assert!(!going(10, &resumed, &ticks(ok(), ok(), None)), "a follower resumed since the tick waits for the next one");
        assert!(!going(10, &tasks(false, 0), &ticks(ok(), ok(), ok())), "all of it ran: nothing to come");
    }

    #[test]
    fn a_task_runs_id_names_its_task_and_tick() {
        assert_eq!(task_run("task-nightly-1791747661016"), Some(("nightly".to_string(), 1_791_747_661_016)));
        assert_eq!(task_run("task-my-load-5"), Some(("my-load".to_string(), 5)), "a name with dashes");
        assert_eq!(task_run("task-nightly"), None);
        assert_eq!(task_run("nightly-5"), None, "not a task's run");
    }

    #[test]
    fn one_start_takes_one_schedule_and_refuses_two() {
        let task = |schedule: &str, after: &[&str]| Task { schedule: schedule.into(), sql: "SELECT 1".into(), after: after.iter().map(|a| a.to_string()).collect(), ..Default::default() };
        // (a and b are scheduled, c follows a, d follows a and b, f and g follow each other)
        let all: HashMap<String, Task> = [("a", task("1 hour", &[])), ("b", task("1 day", &[])), ("c", task("", &["a"])), ("d", task("", &["a", "b"])), ("f", task("", &["g"])), ("g", task("", &["f"]))]
            .into_iter()
            .map(|(n, t)| (n.to_string(), t))
            .collect();
        let names = |ns: &[&str]| ns.iter().map(|n| n.to_string()).collect::<Vec<String>>();
        assert!(one_start(&all, &names(&["c"])).is_ok(), "one root");
        assert!(one_start(&all, &names(&["a", "c"])).is_ok(), "the same root twice is one");
        assert!(one_start(&all, &[]).is_ok(), "nothing to follow");
        for after in [vec!["a", "b"], vec!["d"], vec!["c", "b"]] {
            let e = one_start(&all, &names(&after)).unwrap_err();
            assert!(e.to_string().contains("2 different schedules"), "{after:?}: {e}");
            assert_eq!(crate::codes::of(&e).to_string(), "42P17", "{after:?}");
        }
        assert!(one_start(&all, &names(&["f"])).unwrap_err().to_string().contains("follow itself"), "a loop");
        assert!(one_start(&all, &names(&["nobody"])).unwrap_err().to_string().contains("no task nobody"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_remembers_whether_its_owner_made_it() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-task-owner-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // (what the wire says is no say: `owner` is signed where CREATE TASK runs, by its owner's program)
        let sent = Task { schedule: "5 minutes".into(), sql: "SELECT 1".into(), owner: Some("theirs".into()), ..Default::default() };
        create_task(&lake, "theirs", sent, false).await?;
        let stored = lake.cat.get::<Task>(&task_key("theirs")).await?.context("no task theirs")?;
        assert!(stored.owner.is_none(), "a task made with no owner is no one's");
        let _ = lake.owner_key.set("k1".into());
        let owned = Task { schedule: "5 minutes".into(), sql: "SELECT 1".into(), ..Default::default() };
        crate::ext::scope(true, create_task(&lake, "mine", owned, false)).await?;
        let stored = lake.cat.get::<Task>(&task_key("mine")).await?.context("no task mine")?;
        let mark = stored.owner.clone().context("the owner's task is signed")?;
        assert!(owners(&lake, Some(mark.as_str()), &stored.what("mine")), "the owner's task carries its owner's mark");
        // (the mark is of what the task does: not of its name, its SQL, its WHEN or its options; ALTER TASK's SUSPEND is none of that)
        let holds = |t: Task| owners(&lake, Some(mark.as_str()), &t.what("mine"));
        assert!(!holds(Task { sql: "SELECT 2".into(), ..stored.clone() }), "another statement is not the owner's task");
        assert!(!holds(Task { when: Some("1 = 1".into()), ..stored.clone() }), "another WHEN is not the owner's task");
        assert!(!holds(Task { with: TaskOptions { on_failure: Some("notify".into()), ..Default::default() }, ..stored.clone() }), "other options are not the owner's task");
        assert!(!owners(&lake, Some(mark.as_str()), &stored.what("theirs")), "the mark is of its own name");
        assert!(holds(Task { suspended: true, ..stored.clone() }), "a suspended task is still the owner's");
        // (a reader of the same lake with another program's key, or with none, verifies no mark of this one)
        let other = Lake::open(dir.to_str().unwrap(), false, false, crate::node_state::NodeState::unhosted()).await?;
        let _ = other.owner_key.set("k2".into());
        assert!(!owners(&other, Some(mark.as_str()), &stored.what("mine")), "another program's key signs no mark of this owner's");
        let none = Lake::open(dir.to_str().unwrap(), false, false, crate::node_state::NodeState::unhosted()).await?;
        assert!(!owners(&none, Some(mark.as_str()), &stored.what("mine")), "a lake with no owner's key verifies no mark");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_asked_run_is_the_owners_only_when_the_owner_asked() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-tick-owner-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let _ = lake.owner_key.set("k1".into());
        let mut owned = Task { schedule: "5 minutes".into(), sql: "SELECT 1".into(), ..Default::default() };
        owned.owner = signed(&lake, &owned.what("owned"));
        let theirs = Task { schedule: "5 minutes".into(), sql: "SELECT 1".into(), ..Default::default() };
        let mut scheduled = Tick { at: 1, ..Default::default() }; // (the scheduler's, for the owner's task)
        scheduled.owner = signed(&lake, &scheduled.what("owned"));
        let mut asked = Tick { at: 2, asked: true, ..Default::default() }; // (the owner's EXECUTE TASK)
        asked.owner = signed(&lake, &asked.what("owned"));
        let superuser = Tick { at: 3, asked: true, ..Default::default() }; // (a superuser's EXECUTE TASK: no mark)
        assert!(scheduled.as_owner(&lake, "owned", &owned), "a scheduled tick of the owner's task is the owner's");
        assert!(!Tick { at: 1, ..Default::default() }.as_owner(&lake, "owned", &owned), "an unsigned tick is no one's");
        assert!(!scheduled.as_owner(&lake, "owned", &theirs), "a signed tick of a task with no owner is not the owner's run");
        assert!(asked.as_owner(&lake, "owned", &owned), "the owner's EXECUTE TASK of the owner's task is the owner's");
        assert!(!superuser.as_owner(&lake, "owned", &owned), "a superuser's EXECUTE TASK of the owner's task is not: its folders are its own");
        let mut edited = scheduled.clone();
        edited.params.insert("day".into(), serde_json::json!(1));
        assert!(!edited.as_owner(&lake, "owned", &owned), "a tick whose values changed after it was signed is no one's");
        let mut edited = scheduled.clone();
        edited.result = Some("42".into());
        assert!(!edited.as_owner(&lake, "owned", &owned), "a tick whose result changed after it was signed is no one's");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_undropped_task_is_the_owners_only_when_the_owner_undrops_it() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-undrop-owner-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let _ = lake.owner_key.set("k1".into());
        let node = crate::auth::Principal::node();
        for (by_owner, name) in [(true, "mine"), (false, "taken")] {
            let task = Task { schedule: "5 minutes".into(), sql: "SELECT 1".into(), ..Default::default() };
            crate::ext::scope(true, create_task(&lake, name, task, false)).await?;
            let mut tick = Tick { at: 1, ..Default::default() };
            tick.owner = signed(&lake, &tick.what(name));
            lake.cat.commit(vec![(tick_key(name), json(&tick))], &[]).await?;
            crate::ext::scope(true, drop_task(&lake, name, false, "pondra")).await?; // (the owner drops it)
            crate::ext::scope(by_owner, crate::undrop::undrop(&lake, "task", name, &node)).await?;
            let task = lake.cat.get::<Task>(&task_key(name)).await?.context("the task is back")?;
            let tick = lake.cat.get::<Tick>(&tick_key(name)).await?.context("its tick is back")?;
            assert_eq!(tick.as_owner(&lake, name, &task), by_owner, "{name}: the owner's again only when the owner undropped it");
            assert_eq!(task.owner.is_some() && tick.owner.is_some(), by_owner, "{name}: another's UNDROP keeps no mark");
        }
        Ok(())
    }

    /// `last_result` shows the value its record keeps as SQL (`arrow_cast('6', 'Int64')`), not the cast; NULL is NULL.
    #[test]
    fn a_results_column_shows_the_value_not_its_cast() {
        assert_eq!(shown_result("arrow_cast('6', 'Int64')").as_deref(), Some("6"));
        assert_eq!(shown_result("arrow_cast('it''s', 'Utf8')").as_deref(), Some("it's"));
        assert_eq!(shown_result("arrow_cast(NULL, 'Int64')"), None);
        assert_eq!(shown_result("arrow_cast('2026-12-22T10:00:00', 'Timestamp(Microsecond, None)')").as_deref(), Some("2026-12-22T10:00:00"));
        assert_eq!(shown_result("make_array(1, 2)").as_deref(), Some("make_array(1, 2)"), "other calls as they are");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owners_run_reads_only_the_owners_results() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-result-owner-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let _ = lake.owner_key.set("k1".into());
        let up = |owner: Option<String>| Tick { at: 7, done: true, status: Some("ok".into()), result: Some("42".into()), owner, ..Default::default() };
        let sql = "SELECT pondra.result('up')";
        lake.cat.commit(vec![(tick_key("up"), json(&up(None)))], &[]).await?;
        assert_eq!(crate::ext::scope(true, results(&lake, sql, 7)).await, "SELECT (NULL)", "an owner's run reads no one else's result");
        assert_eq!(results(&lake, sql, 7).await, "SELECT (42)", "a run that isn't the owner's reads results as today");
        let mut own = up(None);
        own.owner = signed(&lake, &own.what("up"));
        lake.cat.commit(vec![(tick_key("up"), json(&own))], &[]).await?;
        assert_eq!(crate::ext::scope(true, results(&lake, sql, 7)).await, "SELECT (42)", "the owner's own result is read");
        Ok(())
    }
}
