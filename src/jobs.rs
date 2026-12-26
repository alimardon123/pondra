//! The node's background jobs' turns (step 11, J1): a job runs once at a time here; one made again under its name waits
//! for the old one's run to end, then starts afresh; one that keeps failing backs off, 1 s doubling to 30 s. Each caller
//! keeps its own pace in the job's runs (`Runs::own`) and says when a turn is due (`Turns::take`'s `ready`).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use datafusion::arrow::record_batch::RecordBatch;

/// How a job's runs have gone on this node: how many failed in a row, and the last one's error.
#[derive(Default)]
pub(crate) struct Failures {
    pub(crate) failures: u32,
    error: Option<String>,
    /// When the failures in a row began.
    since: Option<crate::clock::Instant>,
}

impl Failures {
    /// A run ended: `error` None if it worked. `what` starts the log line ("emission of v", "materialized view v"); an
    /// error is logged when it is new, not at every try.
    pub(crate) fn note(&mut self, what: &str, error: Option<String>) {
        match error {
            None => (self.failures, self.error, self.since) = (0, None, None),
            Some(e) => {
                if self.error.as_ref() != Some(&e) {
                    eprintln!("{what}: {e}");
                }
                (self.failures, self.error) = (self.failures + 1, Some(e));
                self.since.get_or_insert_with(crate::clock::Instant::now);
            }
        }
    }

    /// Whether its runs have kept failing for longer than `hold` (two in a row at least).
    pub(crate) fn failing_longer_than(&self, hold: Duration) -> bool {
        self.failures >= 2 && self.since.is_some_and(|t| t.elapsed() > hold)
    }

    /// The last error, once two runs in a row failed (one may be passing).
    pub(crate) fn failing(&self) -> Option<String> {
        if self.failures >= 2 { self.error.clone() } else { None }
    }

    /// The pause before the next run: none, then 1 s doubling to 30 s.
    pub(crate) fn backoff(&self) -> Duration {
        if self.failures == 0 { Duration::ZERO } else { Duration::from_secs((1u64 << self.failures.min(6)).min(60) / 2) }
    }
}

/// One job's runs here: which job of its name it is (`of`), whether a run of it is going, how its runs went, what its
/// last took (as its caller measures it), and its caller's own pace.
#[derive(Default)]
pub(crate) struct Runs<P> {
    of: String, // (the job's identity: one made again under its name has another)
    pub(crate) running: bool,
    pub(crate) failed: Failures,
    pub(crate) took: Duration,
    pub(crate) own: P,
}

impl<P> Runs<P> {
    /// Which job of its name these runs are (its identity: one made again under the name has another).
    pub(crate) fn of(&self) -> &str { &self.of }
}

/// The turns of a lake's jobs here, by job name (part of a caller's lake state: views' `Kept`, rerun's `Kept`). A
/// caller's `carry`, `ready` and `f` run under its lock, so none of them takes a turn.
#[derive(Default)]
pub(crate) struct Turns<P>(Arc<Mutex<HashMap<String, Runs<P>>>>);

impl<P> Turns<P> {
    /// Its jobs' runs, a poisoned lock used as it is (a turn is given back in a Drop, a panic's too).
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Runs<P>>> { self.0.lock().unwrap_or_else(|e| e.into_inner()) }
    /// `f` on `job`'s runs, whichever job of the name it is, if it has any.
    pub(crate) fn with<R>(&self, job: &str, f: impl FnOnce(&mut Runs<P>) -> R) -> Option<R> { self.lock().get_mut(job).map(f) }
    /// Why the job `of` named `job` keeps failing here, if it does (`Failures::failing`).
    pub(crate) fn failing(&self, job: &str, of: &str) -> Option<String> { self.lock().get(job).filter(|r| r.of == of).and_then(|r| r.failed.failing()) }
    /// Whether the job `of` named `job` has kept failing for longer than `hold` (`Failures::failing_longer_than`).
    pub(crate) fn failing_longer_than(&self, job: &str, of: &str, hold: Duration) -> bool { self.lock().get(job).is_some_and(|r| r.of == of && r.failed.failing_longer_than(hold)) }
    /// Forgets the jobs `keep` says no to (dropped): a run of one still going then ends leaving the runs of its name be.
    pub(crate) fn retain(&self, mut keep: impl FnMut(&str) -> bool) { self.lock().retain(|job, _| keep(job)) }
    /// `retain` for the jobs not running: a running one's entry stays until a look after its run ends (a job made again
    /// under its name meanwhile would otherwise run beside it, and its end free the new one's turn).
    pub(crate) fn retain_idle(&self, mut keep: impl FnMut(&str) -> bool) { self.lock().retain(|job, r| r.running || keep(job)) }
}

impl<P: Default> Turns<P> {
    /// `job`'s runs in `jobs`, made if it has none: its name copied only then (the runner looks at each kind at every wake).
    fn entry<'a>(jobs: &'a mut HashMap<String, Runs<P>>, job: &str) -> &'a mut Runs<P> {
        if !jobs.contains_key(job) {
            jobs.insert(job.to_string(), Runs::default());
        }
        jobs.get_mut(job).expect("made above")
    }

    /// `job`'s turn to run for the job `of` (its identity), if no run of it is going here and `ready` (its caller's pace,
    /// asked only then; it may note the turn in the job's runs) says so. A job made again under its name (another `of`)
    /// waits for the old one's run to end, then starts afresh, keeping only what `carry` takes of the old one's own pace.
    pub(crate) fn take(&self, job: &str, of: &str, carry: impl FnOnce(&mut P) -> P, ready: impl FnOnce(&mut Runs<P>) -> bool) -> Option<Turn<P>> {
        let mut jobs = self.lock();
        let runs = Self::entry(&mut jobs, job);
        if runs.of != of {
            if runs.running {
                return None; // (the old job's run is still going: the new one waits for it to end)
            }
            *runs = Runs { of: of.to_string(), own: carry(&mut runs.own), ..Default::default() };
        }
        if runs.running || !ready(runs) {
            return None;
        }
        runs.running = true;
        Some(Turn { turns: Turns(self.0.clone()), job: job.to_string(), of: of.to_string(), ended: false })
    }

    /// `f` on `job`'s runs, made if it has none (a job yet to take its first turn here: rerun's REFRESH asks).
    pub(crate) fn with_new<R>(&self, job: &str, f: impl FnOnce(&mut Runs<P>) -> R) -> R { f(Self::entry(&mut self.lock(), job)) }
}

/// A job's turn to run here, given back once (`end`) as its run ends, or as it is dropped unfinished (a panic, or its
/// node stopped): its job is then free for its next turn. A drop notes no failure: a caller that notes one ends its
/// turn in its own Drop first (views').
pub(crate) struct Turn<P> {
    turns: Turns<P>,
    job: String,
    of: String, // (which job of the name: a run that ends after its job was made again leaves the new one's runs be)
    ended: bool,
}

impl<P> Turn<P> {
    /// The job's name.
    pub(crate) fn job(&self) -> &str { &self.job }
    /// `f` on its job's runs, if they are still its job's (not dropped or made again meanwhile).
    pub(crate) fn with<R>(&self, f: impl FnOnce(&mut Runs<P>) -> R) -> Option<R> { self.turns.lock().get_mut(&self.job).filter(|r| r.of == self.of).map(f) }
    /// Ends the run, once (later calls do nothing): `f` on its job's runs (as `with`), and the job free for its next turn.
    pub(crate) fn end(&mut self, f: impl FnOnce(&mut Runs<P>)) {
        if !std::mem::replace(&mut self.ended, true) {
            self.with(|runs| {
                f(runs);
                runs.running = false;
            });
        }
    }
}

impl<P> Drop for Turn<P> {
    fn drop(&mut self) { self.end(|_| ()) }
}

/// How a kind of job is woken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wakes {
    /// By a commit (the lake's `hwm`), and at most the node's `task_ms` apart without one (`start`'s `quiet`).
    Commits,
    /// Every this long.
    Every(Duration),
    /// By a commit, and at most this long apart without one (its own time, not `start`'s `quiet`).
    CommitsOr(Duration),
    /// By a loud commit (one a read sees: `Catalog::version` moves past what its last run left), no sooner than a round
    /// (`Paces::round`) after its last run BEGAN, and at least every five rounds: the paced tiering round's pace. The
    /// history's commits (the statements' log, written every second while anyone queries) never move `Catalog::version`,
    /// and neither does a round's own commit once it is over, so they set no pace: a round woken by each one held the
    /// lake's next write back up to a round (freshness.py: Delta and Iceberg 1 s after the ack instead of 30 ms). A
    /// commit that came while it ran counts once it ends (`Due::from`: any commit, since its own round may have made
    /// one). A round runs on the queries' runtime (`Tasks::aside`): its sorts and merges keep cores busy, and the
    /// requests this node serves don't wait for them (a key lookup 20-560 ms for 3 s after a 2M-row upsert, on the
    /// node's runtime).
    Round,
}

/// Where a kind of job runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum On {
    /// The node that leads the lake (it holds the sequencer).
    Leader,
    /// Every node that writes: not a reader.
    Writers,
    /// The leader, where the node tiers by itself (`Paces::round`).
    Rounds,
    /// Every node, readers too (the telemetry push: each node sends its own metrics).
    Every,
}

/// The node's paces for its kinds: `quiet` (how long a `Commits` kind waits for a commit at most: the node's `task_ms`),
/// and `round` (a tiering round's period: the node's `tier_secs`; None when the node tiers only when asked: /tier,
/// CHECKPOINT), and `every` (a test's cap on every `Every` and `CommitsOr` kind's period: `PONDRA_TEST_EVERY_SECS`; None
/// on a node).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Paces {
    pub(crate) quiet: Duration,
    pub(crate) round: Option<Duration>,
    pub(crate) every: Option<Duration>,
}

/// A run of a kind of job: its own future, on a clone of the node's `App`.
pub(crate) type Run = fn(crate::app::App) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;

/// A kind of the node's background jobs: how it is woken, where it runs, and its run (`Kinds`, `start`).
pub(crate) struct Kind {
    /// Its name: its job's in `Turns`, and how its failures are logged ("{name}: {error}").
    pub(crate) name: &'static str,
    pub(crate) wakes: Wakes,
    pub(crate) on: On,
    /// The `/metrics` job its failures count under (`metrics::JOBS`).
    pub(crate) counted: &'static str,
    pub(crate) run: Run,
    /// The extension that adds it.
    pub(crate) extension: &'static str,
    /// Runs on a backup too (`gated`): its run does a backup's part itself (`App::tier_step`: `backup::tend`).
    pub(crate) backups: bool,
    /// A panic in its run stops the node, as a `Vital::Stop` loop's did (tiering's and compaction's crash points: tier.rs
    /// `maybe_crash`, which the sim's crash test relies on).
    pub(crate) vital: bool,
    /// The catalog's prefixes its run starts from (the records of its views, tasks or feeds; empty: it always runs). With
    /// none under them, its turn starts no run once a run has seen them so (the one after the last went, which cleans up
    /// after it): every commit woke each such kind on a node without any, a task aside on the queries' runtime each, about
    /// 0.1 ms of CPU per write (12-20, pgbench).
    pub(crate) looks_at: &'static [&'static str],
}

/// The registry's section of job kinds: each once, by name (`start` runs them).
#[derive(Default)]
pub(crate) struct Kinds(Vec<&'static Kind>);

impl crate::registry::Section for Kinds {
    const NAME: &'static str = "job kinds";

    // (two kinds of one name would share one turn: the second would never run while the first does)
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        for (i, k) in self.0.iter().enumerate() {
            if let Some(o) = self.0[..i].iter().find(|o| o.name == k.name) {
                return Err(format!("job kind {} is added twice ({} and {})", k.name, o.extension, k.extension));
            }
        }
        Ok(())
    }
}

impl Kinds {
    /// One more kind.
    pub(crate) fn add(&mut self, k: &'static Kind) { self.0.push(k) }
    /// Every kind, in the order they were added (a wake starts the due ones in it).
    pub(crate) fn all(&self) -> &[&'static Kind] { &self.0 }
}

/// Whether the node's jobs may run on its lake now: a backup's run none (ADR-070: its views and tasks follow nothing,
/// its emissions are frozen).
pub(crate) fn gated(lake: &crate::store::Lake) -> bool { crate::backup::frozen(lake) }

/// The lake's job runner (`start`): each kind's turn and pace on this node, and what wakes its runner (a run's end, an ask).
pub(crate) struct Runner {
    turns: Turns<Due>,
    wake: tokio::sync::Notify,
}

impl crate::lake_state::LakeState for Runner {
    const NAME: &'static str = "job runner";
    const ABOUT: &'static str = "each job kind's turn and pace on this node, and what wakes its runner (a run's end, an ask)";
    fn make() -> Self { Runner { turns: Turns::default(), wake: tokio::sync::Notify::new() } }
}

/// Asks the runner to run `kind` at its next look, due or not (its backoff still holds): a mark made during a run survives
/// to the look after its end (`take` never calls `ready` while a kind runs), and a wake with no one waiting keeps its permit.
pub(crate) fn ask(lake: &crate::store::Lake, kind: &str) {
    if let Ok(r) = lake.state::<Runner>() {
        r.ask(kind);
    }
}

/// `ask`, for `at`: `kind` runs again by then (sooner, if it is due or asked sooner).
pub(crate) fn ask_at(lake: &crate::store::Lake, kind: &str, at: crate::clock::Instant) {
    if let Ok(r) = lake.state::<Runner>() {
        r.turns.with_new(kind, |t| t.own.at = Some(t.own.at.map_or(at, |was| was.min(at))));
        r.wake.notify_one();
    }
}

/// The records under the catalog's `prefix` changed (a view made or dropped, a task or a feed made): asks each kind whose
/// run starts from them (`Kind::looks_at`). Their commit is the catalog's alone, and the runner wakes with the log's.
pub(crate) fn records_changed(lake: &crate::store::Lake, prefix: &str) {
    for k in crate::registry::get().section::<Kinds>().all().iter().filter(|k| k.looks_at.contains(&prefix)) {
        ask(lake, k.name);
    }
}

/// Whether `kind` was asked for since this was last called.
#[cfg(test)]
pub(crate) fn asked_for(lake: &crate::store::Lake, kind: &str) -> bool {
    lake.state::<Runner>().is_ok_and(|r| r.turns.with(kind, |t| std::mem::take(&mut t.own.dirty)).unwrap_or(false))
}

impl Runner {
    /// `ask`, for one that keeps the runner (a turn that asks as it ends).
    pub(crate) fn ask(&self, kind: &str) {
        self.turns.with_new(kind, |t| t.own.dirty = true);
        self.wake.notify_one();
    }
}

/// Kind `k`'s run: a vital kind's panic stops the node (`spawns::stops_the_node`); any other's is its failure, noted as
/// an error's is, with its backoff and `job_failed` (12-09 audit M1: it ran again at every commit).
pub(crate) async fn run_of(k: &Kind, a: crate::app::App) -> anyhow::Result<()> {
    let run = (k.run)(a.clone());
    match k.vital {
        true => crate::spawns::stops_the_node(a.lake.node.tasks.life(), run).await,
        false => crate::spawns::erring(run).await,
    }
}

/// The node's runner: one task that starts each kind of job when it is due (`Wakes`) and its turn is free (`Turns`, the
/// job named by its kind), aside on the queries' runtime, for the kinds that run on this node (`On`: `leader`, `reader`
/// as `node::keep` decides them). Woken by a commit, an ask (`ask`) or the soonest due time; `quiet`: how long a `Commits`
/// kind waits for a commit at most (the node's `task_ms`). A failure is noted (logged once while it repeats: "{kind}: {error}"),
/// counted under the kind's `counted`, and backs the kind off.
pub(crate) fn start(app: &crate::app::App, leader: bool, reader: bool, paces: Paces) {
    let r = match app.lake.state::<Runner>() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("job kinds: {e:#}");
            return;
        }
    };
    let kinds: Vec<&'static Kind> = crate::registry::get().section::<Kinds>().all().iter().copied()
        .filter(|k| match k.on { On::Leader => leader, On::Writers => !reader, On::Rounds => leader && paces.round.is_some(), On::Every => true }).collect();
    if kinds.is_empty() {
        return;
    }
    let app = app.clone();
    let node = app.lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let mut commits = app.lake.hwm.subscribe();
        loop {
            let now = crate::clock::now();
            let held = gated(&app.lake); // (a backup runs only the kinds that `backups`: the others are looked at again after `quiet`)
            // (a node waiting to restart to follow a newer leader (`cluster::Cluster::before_following`) starts nothing it couldn't
            // commit: its runs going on finish or fail)
            let following = app.lake.node.drain.following();
            for k in kinds.iter().copied().filter(|k| !following && (!held || k.backups)) {
                // (its turn when it is due and its backoff is over; the start noted: no commit since, started now)
                let due_now = |x: &Runs<Due>| due(k.wakes, &x.own, now, &paces) && x.own.after.is_none_or(|t| t <= now);
                // (nothing under its `looks_at`, looked at only when its turn is free and due)
                let bare = !k.looks_at.is_empty() && r.turns.with(k.name, |x| !x.running && due_now(x)).unwrap_or(true) && nothing_at(&app.lake, k.looks_at).await;
                let ready = |x: &mut Runs<Due>| {
                    let go = due_now(x);
                    if go {
                        (x.own.dirty, x.own.at, x.own.last, x.own.began, x.own.from) = (false, None, Some(now), Some(now), *app.lake.hwm.borrow());
                        if std::mem::replace(&mut x.own.bare, bare) && bare {
                            // (its last turn saw nothing either, and passed: one that found nothing, no run; the times set
                            // above are a look's, `last` putting the next look off by `quiet`)
                            x.failed.note(k.name, None);
                            x.own.after = None;
                            return false;
                        }
                    }
                    go
                };
                let Some(mut turn) = r.turns.take(k.name, k.name, std::mem::take, ready) else { continue };
                let (a, r) = (app.clone(), r.clone());
                app.lake.node.tasks.aside(crate::spawns::Node, async move {
                    // (its span: a run of its own, not the telemetry kind's, whose pushes would fill the queue it empties)
                    let begun = (k.name != "telemetry").then(|| crate::telemetry::begin_root(&a.lake)).flatten();
                    let t = crate::clock::Instant::now();
                    let out = run_of(k, a.clone()).await;
                    a.lake.node.metrics.job_ran(k.counted, t.elapsed());
                    let failed = out.is_err();
                    if let Some(begun) = begun {
                        crate::telemetry::job_ended(&a.lake, begun, k.name, failed, t.elapsed());
                    }
                    if failed {
                        a.lake.node.metrics.job_failed(k.counted);
                    }
                    turn.end(|x| {
                        x.own.last = Some(crate::clock::now()); // (its next time counts from its end, as today's loops slept after each pass)
                        // (a failed run's commit or ask is still to be done: again, once its backoff is over. An `Every` kind at its own time)
                        x.own.dirty |= failed && !matches!(k.wakes, Wakes::Every(_));
                        if k.wakes == Wakes::Round {
                            // (a commit that came while it ran counts: `Due::from`)
                            x.own.left = a.lake.cat.version();
                            x.own.dirty |= *a.lake.hwm.borrow() != x.own.from;
                        }
                        x.own.bare &= !failed; // (a failed run saw something: the next bare turn runs it again, after its backoff)
                        x.failed.note(k.name, out.err().map(|e| format!("{e:#}")));
                        x.own.after = (x.failed.failures > 0).then(|| crate::clock::now() + x.failed.backoff());
                    });
                    r.wake.notify_one(); // (the runner looks again: this kind may be due already)
                });
            }
            // (the next wake: a commit, a run's end, or the soonest time a kind not running is due by)
            let next = kinds.iter().filter(|k| !following && (!held || k.backups)).filter_map(|k| r.turns.with(k.name, |x| if x.running { None } else { next_due(k.wakes, &x.own, &paces) }).flatten()).min();
            let at = next.unwrap_or(now + paces.quiet).max(now + Duration::from_millis(20));
            tokio::select! {
                changed = commits.changed() => match changed {
                    Ok(()) => kinds.iter().for_each(|k| match k.wakes {
                        Wakes::Commits | Wakes::CommitsOr(_) => r.turns.with_new(k.name, |x| x.own.dirty = true),
                        Wakes::Round => r.turns.with_new(k.name, |x| if !x.running { x.own.dirty |= app.lake.cat.version() != x.own.left }), // (only a loud commit after its run: the history's and its own leave `version` as it was)
                        Wakes::Every(_) => {}
                    }),
                    Err(_) => return, // (the lake closed)
                },
                () = r.wake.notified() => {}
                () = tokio::time::sleep_until(at) => {}
            }
        }
    });
}

/// A kind's pace in its runs (`Runs::own`): a commit since its last start (`dirty`), when its last run started (`began`,
/// and `from`: the log's last committed segment then) and ended (`last`, `left`: the catalog's version then), the
/// backoff, a time it was asked for (`at`: `ask_at`), and whether its last turn found nothing under its `looks_at`
/// (`bare`). Set to its start while it runs, so a run isn't started twice.
#[derive(Default)]
pub(crate) struct Due {
    dirty: bool,
    at: Option<crate::clock::Instant>,
    last: Option<crate::clock::Instant>,
    after: Option<crate::clock::Instant>,
    began: Option<crate::clock::Instant>,
    from: u64,
    left: Option<u64>,
    bare: bool,
}

/// Whether the catalog holds no record under any of `prefixes`: a bounded look (`Catalog::scan_first`, in memory on the
/// leader), a slow or failed one counting as something there (the runner waits no longer for it, and the run says why).
async fn nothing_at(lake: &crate::store::Lake, prefixes: &[&str]) -> bool {
    for p in prefixes {
        let end = crate::records::end(p);
        match tokio::time::timeout(Duration::from_millis(100), lake.cat.scan_first(p, &end, 1)).await {
            Ok(Ok(found)) if found.is_empty() => {}
            _ => return false,
        }
    }
    true
}

/// How long after its last run a kind woken by `wakes` is due by time alone: `quiet` for a `Commits` kind, its own for an
/// `Every` or `CommitsOr` one. (A `Round`'s pace is `due`'s.)
fn period(wakes: Wakes, paces: &Paces) -> Duration {
    match wakes {
        Wakes::Commits => paces.quiet,
        Wakes::Every(p) | Wakes::CommitsOr(p) => paces.every.map_or(p, |e| e.min(p)),
        Wakes::Round => unreachable!("a round's pace is due's"),
    }
}

/// Whether a kind woken by `wakes` is due at `now` (`d` its pace): never run; dirty (a commit since its last run, for a
/// `Commits` or `CommitsOr` kind, or an ask: any kind); the time it was asked for; else its `period` since its last run ended. A `Round` is due a round
/// after its last run began, and then only when dirty or four rounds after its run ended (`Wakes::Round`).
fn due(wakes: Wakes, d: &Due, now: crate::clock::Instant, paces: &Paces) -> bool {
    if wakes == Wakes::Round {
        return match (d.began, paces.round) {
            (None, _) => true,
            (_, None) => false,
            (Some(b), Some(r)) => now >= b + r && (d.dirty || now >= d.last.map_or(b + r, |end| end.max(b + r)) + 4 * r),
        };
    }
    match d.last {
        None => true,
        Some(last) => d.dirty || d.at.is_some_and(|t| now >= t) || now >= last + period(wakes, paces),
    }
}

/// When a kind woken by `wakes` is next due by time alone (`period`'s, a `Round`'s as `due`'s; the time it was asked for,
/// if sooner; at once, if dirty already), or its backoff ends, whichever is later.
fn next_due(wakes: Wakes, d: &Due, paces: &Paces) -> Option<crate::clock::Instant> {
    let at = match wakes {
        Wakes::Round => {
            let (b, r) = (d.began?, paces.round?);
            if d.dirty { b + r } else { d.last.map_or(b + r, |end| end.max(b + r)) + 4 * r }
        }
        _ => match d.last? {
            last if d.dirty => last,
            last => d.at.map_or(last + period(wakes, paces), |t| t.min(last + period(wakes, paces))),
        },
    };
    Some(d.after.map_or(at, |a| a.max(at)))
}

// ---------------------------------------------------------------- a job's input (J6)

/// What a job reads (step 11, J6): `table`'s rows the commits (after, upto] wrote, and what woke the job to read them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Input {
    pub(crate) table: String,
    pub(crate) after: u64,
    pub(crate) upto: u64,
    pub(crate) by: By,
}

/// What woke a job to read its input: its source's commits (a view's run, a streaming task's shard).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum By {
    Commits,
}

impl Input {
    /// `table`'s rows its commits (after, upto] wrote.
    pub(crate) fn commits(table: &str, after: u64, upto: u64) -> Input { Input { table: table.to_string(), after, upto, by: By::Commits } }
}

/// The rows an input's commits wrote, each once, under the names SQL knows, with their system columns (the commit that
/// wrote each: `_version`): `added`, what they wrote (the log's rows, the files file commits added), and `gone`, what they
/// took away (the old versions they put in `{table}$deleted`, the rows of the files file commits took out: ADR-029 §7).
/// Read from the commits themselves, never from the table's files, where a compacted file holds many commits' rows and
/// one commit's read them all; both in the table's columns now (a column added since is NULL in older rows). A row written
/// and taken away within the range is on both sides: a run that reads keys touches its key once more, and one that takes
/// the added rows as they are (`rerun::added`) only does so when nothing was taken away.
pub(crate) struct Wrote {
    pub(crate) added: Vec<RecordBatch>,
    pub(crate) gone: Vec<RecordBatch>,
    /// Their columns, as SQL names them: the table's, then its system columns.
    pub(crate) schema: datafusion::arrow::datatypes::SchemaRef,
    meta: crate::store::TableMeta,
}

/// `wrote`'s `added` alone, without the system columns, for a job that reads a table's new rows only (a streaming task's
/// shard): the log's rows and file commits' rows, as the log's readers take them (`query::tail`); what the commits took
/// away isn't read.
pub(crate) async fn added(lake: &crate::store::Lake, input: &Input) -> anyhow::Result<Vec<RecordBatch>> {
    let Input { table, after, upto, by: By::Commits } = input;
    crate::query::tail(lake, table, *after, Some(*upto), false).await
}

/// What `input`'s commits wrote (`Wrote`).
pub(crate) async fn wrote(lake: &crate::store::Lake, input: &Input) -> anyhow::Result<Wrote> {
    use crate::store::{table_key, TableMeta};
    use anyhow::Context;
    let Input { table, after, upto, by: By::Commits } = input;
    let meta: TableMeta = lake.cat.get(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    let stored = crate::sys::with_sys(&meta).schema()?;
    let schema = meta.to_logical(&RecordBatch::new_empty(stored.clone()))?.schema();
    let fit = |m: &TableMeta, b: &RecordBatch| crate::query::conform(&m.to_logical(b)?, &schema);
    let mut added = vec![];
    for b in crate::query::tail_of(lake, table, *after, Some(*upto), false, true, true).await? {
        added.push(fit(&meta, &b)?);
    }
    let mut gone = vec![];
    let deleted = crate::sys::deleted(table);
    if let (true, Some(d)) = (meta.changed, lake.cat.get::<TableMeta>(&table_key(&deleted)).await?) {
        for b in crate::query::tail_of(lake, &deleted, *after, Some(*upto), false, true, false).await? {
            gone.push(fit(&d, &b)?);
        }
    }
    for b in crate::change::taken_out(lake, table, *after, Some(*upto)).await? {
        gone.push(fit(&meta, &crate::query::conform(&b, &stored)?)?);
    }
    Ok(Wrote { added, gone, schema, meta })
}

/// `wrote` as one frame (`change`'s two in one).
pub(crate) async fn changed(lake: &crate::store::Lake, input: &Input) -> anyhow::Result<datafusion::prelude::DataFrame> {
    let (wrote, gone) = change(lake, input).await?;
    Ok(match gone {
        Some(g) => wrote.union(g)?,
        None => wrote,
    })
}

/// `wrote` as frames for a view's run (`rerun`): the rows its commits wrote, and those they took away (None: none), each in
/// the table's columns and its system columns (`_version`, the commit that wrote it, which a view of each key's newest row
/// orders them by: `rerun::CHANGED`; a row taken away has its own `_row_id` and `_created_at`, and the version and time of
/// the commit that took it). A range past `few`'s line is read from the table's files by version instead (`scanned`).
pub(crate) async fn change(lake: &crate::store::Lake, input: &Input) -> anyhow::Result<(datafusion::prelude::DataFrame, Option<datafusion::prelude::DataFrame>)> {
    use datafusion::prelude::ident;
    if !few(lake, input).await? {
        return scanned(lake, input).await;
    }
    let Wrote { added, gone, schema, meta } = wrote(lake, input).await?;
    let ctx = datafusion::prelude::SessionContext::new();
    let mut columns: Vec<_> = meta.logical_columns().iter().map(|(c, _)| ident(c)).collect();
    columns.extend(system_columns(&schema)?);
    let frame = |rows: Vec<RecordBatch>| -> anyhow::Result<datafusion::prelude::DataFrame> {
        let rows = datafusion::datasource::MemTable::try_new(schema.clone(), vec![rows])?;
        Ok(ctx.read_table(Arc::new(rows))?.select(columns.clone())?)
    };
    let gone = match gone.is_empty() {
        true => None,
        false => Some(frame(gone)?),
    };
    Ok((frame(added)?, gone))
}

/// How much of a range `change` reads from its commits (`wrote`): the segments that hold the table's rows (its own, its
/// `$deleted`'s, its file commits'), at most `SEGMENTS` of them and `BYTES` of what they hold, as their records say (no
/// segment is read to know). One round of fetches (`query::tail_segments` asks 32 at a time), and the rows held in
/// memory at once. Past either, the table's own files are read by version (`scanned`), as a view's run always did: a
/// long lag or a suspended view (2,000 one-row commits, tiered: from the commits 113-468 bucket reads and 124-130 ms a
/// run, by version 2-3 and 37-40 ms; L1's check of 12-10), or a range too big to hold. So is a range whose rows are
/// mostly in the files its commits added (an INSERT … SELECT's): a commit's read takes each of its files whole, every
/// column, where a read by version takes only the columns the run's plan reads (a view of two columns kept from the
/// change of a 300,000-row INSERT read 4.11 MB from the commit, against 3.38 MB for its query run whole: 12-14).
const SEGMENTS: usize = 32;
const BYTES: u64 = 64 << 20;

/// Is `input`'s range within `change`'s line (`SEGMENTS`, `BYTES`), with no more of its bytes in the files its commits
/// added than in the log's rows?
pub(crate) async fn few(lake: &crate::store::Lake, input: &Input) -> anyhow::Result<bool> {
    let Input { table, after, upto, by: By::Commits } = input;
    let begins = lake.cat.meta(&crate::store::table_key(table)).await?.map_or(0, |m| m.begins()); // (the log before it was made is another table's)
    let deleted = crate::sys::deleted(table);
    let (mut segments, mut bytes, mut logged, mut filed) = (0, 0, 0, 0);
    for (_, seg) in lake.cat.segments(&crate::store::seg_key((*after).max(begins) + 1), &crate::store::seg_key(upto + 1)).await? {
        let parts: u64 = [table, &deleted].into_iter().filter_map(|t| seg.parts.get(t.as_str())).flatten().map(|&(_, len, _)| len).sum();
        let files = seg.files.get(table.as_str());
        let added: u64 = files.into_iter().flat_map(|f| &f.added).map(|d| d.bytes).sum();
        let out: u64 = files.into_iter().flat_map(|f| f.removed.iter().chain(f.deleted.iter().map(|(d, _)| d))).map(|d| d.bytes).sum();
        if !seg.parts.contains_key(table.as_str()) && !seg.parts.contains_key(&deleted) && files.is_none() {
            continue;
        }
        segments += 1;
        bytes += parts + added + out;
        (logged, filed) = (logged + parts, filed + added);
        if segments > SEGMENTS || bytes > BYTES {
            return Ok(false);
        }
    }
    Ok(filed <= logged) // (mostly in files its commits added: by version, the plan's columns of them alone)
}

/// The system columns as `schema`'s rows have them, each NULL where they have none.
fn system_columns(schema: &datafusion::arrow::datatypes::Schema) -> anyhow::Result<Vec<datafusion::logical_expr::Expr>> {
    use datafusion::prelude::{cast, ident, lit};
    crate::sys::columns().into_iter().map(|(c, t)| {
        let t = crate::answer::dtype(&t)?;
        Ok(match schema.column_with_name(&c) {
            Some(_) => cast(ident(&c), t).alias(&c),
            None => lit(datafusion::common::ScalarValue::try_from(&t)?).alias(&c),
        })
    }).collect()
}

/// `change` read from the table's files by version, as the node reads them (its own work).
async fn scanned(lake: &crate::store::Lake, input: &Input) -> anyhow::Result<(datafusion::prelude::DataFrame, Option<datafusion::prelude::DataFrame>)> {
    let Input { table, after, upto, by: By::Commits } = input;
    let node = crate::auth::Principal::node().scope;
    let ctx = crate::query::session_for(lake, &version_of(table), "", Some(*upto), &node).await?;
    by_version(lake, &ctx, table, *after, *upto, &node).await
}

/// What a session that `by_version` reads `table` in is made for.
pub(crate) fn version_of(table: &str) -> String { format!("SELECT {} FROM {}", crate::text::VERSION, crate::write::sql_name(table)) }

/// `change`'s rows of `source`, as `ctx` (a session for `version_of` it, as of `upto`, in `scope`) reads the table: those of
/// `_version` in (after, upto] (a commit's rows are those it wrote), with the old versions its commits put in
/// `{table}$deleted` and the rows file commits took out: lazily, as the plan reads them.
pub(crate) async fn by_version(lake: &crate::store::Lake, ctx: &datafusion::prelude::SessionContext, source: &str, after: u64, upto: u64, scope: &crate::rights::Scope) -> anyhow::Result<(datafusion::prelude::DataFrame, Option<datafusion::prelude::DataFrame>)> {
    use crate::store::{table_key, TableMeta};
    use crate::text::VERSION;
    use anyhow::Context;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use datafusion::prelude::{cast, ident, lit, DataFrame};
    let meta: TableMeta = lake.cat.get(&table_key(source)).await?.with_context(|| format!("no table {source}"))?;
    let within = |df: DataFrame| df.filter(ident(VERSION).gt(lit(after as i64)).and(ident(VERSION).lt_eq(lit(upto as i64))));
    let new = within(ctx.table(crate::query::table_ref(source)).await?)?;
    let columns: Vec<(String, DataType)> = meta.logical_columns().iter().map(|(c, _)| Ok((c.clone(), new.schema().field_with_unqualified_name(c)?.data_type().clone()))).collect::<anyhow::Result<_>>()?;
    let pick = |df: DataFrame| -> anyhow::Result<DataFrame> {
        let mut exprs = columns.iter().map(|(c, t)| match df.schema().has_column_with_unqualified_name(c) {
            true => Ok(cast(ident(c), t.clone()).alias(c)),
            false => Ok(lit(ScalarValue::try_from(t)?).alias(c)), // (a column added since)
        }).collect::<anyhow::Result<Vec<_>>>()?;
        exprs.extend(system_columns(df.schema().as_arrow())?);
        Ok(df.select(exprs)?)
    };
    let wrote = pick(new)?;
    let mut gone: Option<DataFrame> = None;
    let mut add = |df: DataFrame| -> anyhow::Result<()> {
        gone = Some(match gone.take() {
            Some(g) => g.union(df)?,
            None => df,
        });
        Ok(())
    };
    let deleted = crate::sys::deleted(source);
    if let (true, Some(dmeta)) = (meta.changed, lake.cat.get::<TableMeta>(&table_key(&deleted)).await?) {
        let t = crate::query::table_view_once(lake, ctx, &deleted, Arc::new(crate::sys::with_sys(&dmeta)), Some(upto), None, scope).await?;
        add(pick(within(ctx.read_table(crate::query::named(ctx, t, &dmeta, false)?)?)?)?)?;
    }
    let out = crate::change::taken_out(lake, source, after, Some(upto)).await?;
    if out.iter().any(|b| b.num_rows() > 0) {
        let stored = crate::sys::with_sys(&meta).schema()?;
        let out = out.iter().map(|b| meta.to_logical(&crate::query::conform(b, &stored)?)).collect::<anyhow::Result<Vec<_>>>()?;
        add(pick(ctx.read_batches(out)?)?)?;
    }
    Ok((wrote, gone))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_running_job_gets_no_second_turn() {
        let turns = Turns::<()>::default();
        let t = turns.take("j", "a", |_| (), |_| true).expect("its first turn");
        assert!(turns.take("j", "a", |_| (), |_| panic!("asked while it runs")).is_none(), "one run at a time");
        assert!(turns.take("k", "a", |_| (), |_| true).is_some(), "another job's turn is its own");
        drop(t);
        assert!(turns.take("j", "a", |_| (), |_| false).is_none(), "its pace says not yet");
        assert!(turns.take("j", "a", |_| (), |_| true).is_some(), "its run ended: its next turn");
    }

    #[test]
    fn backoff_doubles_to_thirty_seconds() {
        let mut f = Failures::default();
        for (n, secs) in [(0, 0), (1, 1), (2, 2), (3, 4), (4, 8), (5, 16), (6, 30), (20, 30)] {
            f.failures = n;
            assert_eq!(f.backoff(), Duration::from_secs(secs), "after {n} failures");
        }
    }

    #[test]
    fn failures_name_their_error_once_two_in_a_row_failed() {
        const HOLD: Duration = Duration::from_secs(600);
        let mut f = Failures::default();
        f.note("emission of v", Some("boom".into()));
        assert_eq!(f.failing(), None, "one failure is not yet failing");
        f.note("emission of v", Some("boom".into()));
        assert_eq!(f.failing().as_deref(), Some("boom"));
        assert!(!f.failing_longer_than(HOLD), "two failures just now: a filling's source is still held");
        f.since = crate::clock::Instant::now().checked_sub(HOLD + Duration::from_secs(1));
        assert!(f.failing_longer_than(HOLD), "failing past the hold: held no longer");
        f.note("emission of v", Some("boom".into()));
        assert!(f.failing_longer_than(HOLD), "a failure in a row keeps when the failures began");
        f.note("emission of v", None);
        assert_eq!(f.failing(), None, "a run that works ends it");
        assert!(!f.failing_longer_than(HOLD));
    }

    #[test]
    fn a_job_made_again_waits_for_the_old_run_then_starts_afresh() {
        let turns = Turns::<(u32, u32)>::default();
        let carry = |p: &mut (u32, u32)| (p.0, 0);
        let mut a = turns.take("j", "a", carry, |s| {
            s.own = (7, 7);
            true
        }).expect("a's first turn");
        assert!(turns.take("j", "b", carry, |_| true).is_none(), "while a's run is going, b's waits for it to end");
        a.end(|s| {
            s.failed.note("job j", Some("boom".into()));
            s.failed.note("job j", Some("boom".into()));
            s.took = Duration::from_secs(5);
        });
        assert_eq!(turns.failing("j", "a").as_deref(), Some("boom"));
        let b = turns.take("j", "b", carry, |_| true).expect("b's turn once a's run has ended");
        assert_eq!(turns.failing("j", "a"), None, "a's failures are not b's");
        assert_eq!(turns.with("j", |s| (s.failed.failures, s.took, s.own)), Some((0, Duration::ZERO, (7, 0))), "afresh, keeping what carry kept");
        drop(b);

        let mut old = turns.take("j", "a", carry, |_| true).expect("a's turn");
        turns.retain(|_| false);
        let new = turns.take("j", "b", carry, |_| true).expect("b's turn");
        old.end(|s| s.failed.note("job j", Some("a was dropped".into())));
        assert!(turns.take("j", "b", carry, |_| true).is_none(), "b's run is still going");
        assert_eq!(turns.with("j", |s| s.failed.failures), Some(0), "and a's failure is not b's");
        drop(new);
    }

    #[test]
    fn a_dropped_turn_ends_its_run_noting_a_failure_only_where_its_caller_asks() {
        let turns = Turns::<()>::default();
        drop(turns.take("j", "a", |_| (), |_| true).expect("a turn"));
        assert_eq!(turns.with("j", |r| (r.running, r.failed.failures)), Some((false, 0)), "dropped: free, and no failure noted");

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _t = turns.take("j", "a", |_| (), |_| true).expect("a turn");
            panic!("a run panics")
        }));
        assert!(panicked.is_err());
        assert_eq!(turns.with("j", |r| r.running), Some(false), "a turn held across a panic is given back");

        struct Noted(Turn<()>);
        impl Drop for Noted {
            fn drop(&mut self) { self.0.end(|s| s.failed.note("job j", Some("stopped".into()))) }
        }
        drop(Noted(turns.take("j", "a", |_| (), |_| true).expect("a turn")));
        assert_eq!(turns.with("j", |r| r.failed.failures), Some(1), "its caller's Drop noted its failure");

        let mut t = turns.take("j", "a", |_| (), |_| true).expect("a turn");
        t.end(|s| s.failed.note("job j", None));
        t.end(|s| s.failed.note("job j", Some("again".into())));
        drop(t);
        assert_eq!(turns.with("j", |r| r.failed.failures), Some(0), "ended once: a later end and the drop do nothing");
    }

    #[test]
    fn a_kind_is_due_after_a_commit_or_its_time() {
        let now = crate::clock::now();
        let quiet = Duration::from_millis(1000);
        let paces = Paces { quiet, round: None, every: None };
        let mut d = Due::default();
        assert!(due(Wakes::Commits, &d, now, &paces), "never run: due");
        d.last = Some(now);
        assert!(!due(Wakes::Commits, &d, now, &paces), "clean since its last run: not due");
        d.dirty = true;
        assert!(due(Wakes::Commits, &d, now, &paces), "a commit since: due");
        assert_eq!(next_due(Wakes::Commits, &d, &paces), Some(now), "at once, not after its quiet");
        d.dirty = false;
        d.at = Some(now + Duration::from_millis(30));
        assert!(!due(Wakes::Commits, &d, now, &paces) && due(Wakes::Commits, &d, now + Duration::from_millis(30), &paces), "asked for a time: due then");
        assert_eq!(next_due(Wakes::Commits, &d, &paces), d.at, "the time it was asked for");
        d.at = Some(now + quiet * 2);
        assert_eq!(next_due(Wakes::Commits, &d, &paces), Some(now + quiet), "its quiet comes first");
        d.at = None;
        d.last = Some(now - quiet);
        assert!(due(Wakes::Commits, &d, now, &paces), "its time (quiet) since its last run: due");
        let period = Duration::from_millis(500);
        d.last = Some(now - Duration::from_millis(400));
        assert!(!due(Wakes::Every(period), &d, now, &paces), "400 ms of 500: not due");
        d.last = Some(now - period);
        assert!(due(Wakes::Every(period), &d, now, &paces), "its period since its last run: due");
        d.last = Some(now - Duration::from_millis(400));
        assert!(!due(Wakes::CommitsOr(period), &d, now, &paces), "400 ms of 500, no commit: not due (quiet is not its time)");
        d.dirty = true;
        assert!(due(Wakes::CommitsOr(period), &d, now, &paces), "a commit since: due");
        assert!(due(Wakes::Every(period), &d, now, &paces), "an ask (dirty) makes any kind due, within its period too");
        d.dirty = false;
        d.last = Some(now - period);
        assert!(due(Wakes::CommitsOr(period), &d, now, &paces), "its period since its last run: due");
    }

    #[test]
    fn a_test_pace_shortens_an_hourly_period() {
        let now = crate::clock::now();
        let hourly = Wakes::Every(Duration::from_secs(3600));
        let paces = Paces { quiet: Duration::from_millis(50), round: None, every: Some(Duration::from_secs(1)) };
        let d = Due { last: Some(now - Duration::from_millis(900)), ..Default::default() };
        assert!(!due(hourly, &d, now, &paces), "900 ms of the 1 s test period: not due");
        let d = Due { last: Some(now - Duration::from_secs(1)), ..Default::default() };
        assert!(due(hourly, &d, now, &paces), "1 s after its last run: due, not an hour");
        assert_eq!(next_due(hourly, &d, &paces), Some(now), "due at once: its test period is 1 s since the run");
    }

    #[test]
    fn a_round_waits_a_round_then_a_loud_commit_or_five() {
        let now = crate::clock::now();
        let round = Duration::from_millis(500);
        let paces = Paces { quiet: Duration::from_millis(50), round: Some(round), every: None };
        let run = |began: u64, ended: u64, dirty: bool| Due {
            dirty,
            began: Some(now - Duration::from_millis(began)),
            last: Some(now - Duration::from_millis(ended)),
            ..Default::default()
        };
        let d = run(400, 300, true);
        assert!(!due(Wakes::Round, &d, now, &paces), "began 400 ms ago, a round is 500: not due, though dirty");
        assert_eq!(next_due(Wakes::Round, &d, &paces), Some(now + Duration::from_millis(100)), "a round after it began");
        assert!(due(Wakes::Round, &run(500, 400, true), now, &paces), "a round since it began, and dirty: due");
        let d = run(500, 400, false);
        assert!(!due(Wakes::Round, &d, now, &paces), "clean: not due until four rounds after its end");
        assert_eq!(next_due(Wakes::Round, &d, &paces), Some(now + Duration::from_millis(2000)), "its began + 2.5 s");
        assert!(due(Wakes::Round, &run(2500, 2400, false), now, &paces), "four rounds after its end: due");
        let d = run(3000, 1000, false);
        assert!(!due(Wakes::Round, &d, now, &paces), "a long round rests four rounds after its end");
        assert_eq!(next_due(Wakes::Round, &d, &paces), Some(now + Duration::from_millis(1000)), "its end + 2 s");
        let none = Paces { quiet: Duration::from_millis(50), round: None, every: None };
        assert!(!due(Wakes::Round, &run(3000, 1000, true), now, &none), "no round: never due");
        assert_eq!(next_due(Wakes::Round, &run(3000, 1000, true), &none), None, "no round: no time of its own");
        let mut backed = run(400, 300, true);
        backed.after = Some(now + Duration::from_secs(3));
        assert_eq!(next_due(Wakes::Round, &backed, &paces), Some(now + Duration::from_secs(3)), "its backoff, later than began + round");
    }

    #[test]
    fn next_due_waits_out_the_backoff() {
        let now = crate::clock::now();
        let paces = Paces { quiet: Duration::from_millis(50), round: None, every: None };
        let d = Due { dirty: false, last: Some(now), after: Some(now + Duration::from_secs(2)), ..Default::default() };
        assert_eq!(next_due(Wakes::Every(Duration::from_millis(500)), &d, &paces), Some(now + Duration::from_secs(2)));
        let d = Due { dirty: false, last: Some(now), after: None, ..Default::default() };
        assert_eq!(next_due(Wakes::CommitsOr(Duration::from_secs(5)), &d, &paces), Some(now + Duration::from_secs(5)), "CommitsOr: its own time");
        let never = Due::default();
        assert_eq!(next_due(Wakes::Commits, &never, &paces), None, "never run: no time of its own");
    }

    #[tokio::test]
    async fn a_panic_caught_is_its_err() {
        let e = crate::spawns::caught(async { panic!("boom") }).await.expect_err("a panic");
        assert!(e.contains("internal error: boom"), "{e}");
        assert_eq!(crate::spawns::caught(async { 7 }).await, Ok(7));
        // (a job's run, a task's shard, a view's run and its filling: a panic is an error, and an error stays its own)
        use crate::spawns::erring;
        assert!(erring::<u8>(async { panic!("boom") }).await.expect_err("a panic").to_string().contains("boom"));
        assert_eq!(erring::<u8>(async { anyhow::bail!("no rows") }).await.expect_err("an error").to_string(), "no rows");
        assert_eq!(erring(async { Ok(7) }).await.unwrap(), 7);
    }

    #[test]
    fn two_kinds_of_one_name_are_refused() {
        use crate::registry::Section;
        static K: Kind = Kind { name: "k", wakes: Wakes::Commits, on: On::Writers, counted: "tasks", run: |_| Box::pin(async { Ok(()) }), extension: "a", backups: false, vital: false, looks_at: &[] };
        let mut kinds = Kinds::default();
        kinds.add(&K);
        assert!(kinds.check(&crate::registry::Registry::default()).is_ok(), "one kind of its name");
        kinds.add(&K);
        let err = kinds.check(&crate::registry::Registry::default()).expect_err("two of one name");
        assert!(err.contains("job kind k is added twice"), "{err}");
    }
}
