//! The node's background jobs' turns (step 11, J1): a job runs once at a time here; one made again under its name waits
//! for the old one's run to end, then starts afresh; one that keeps failing backs off, 1 s doubling to 30 s. Each caller
//! keeps its own pace in the job's runs (`Runs::own`) and says when a turn is due (`Turns::take`'s `ready`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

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
}

impl<P: Default> Turns<P> {
    /// `job`'s turn to run for the job `of` (its identity), if no run of it is going here and `ready` (its caller's pace,
    /// asked only then; it may note the turn in the job's runs) says so. A job made again under its name (another `of`)
    /// waits for the old one's run to end, then starts afresh, keeping only what `carry` takes of the old one's own pace.
    pub(crate) fn take(&self, job: &str, of: &str, carry: impl FnOnce(&mut P) -> P, ready: impl FnOnce(&mut Runs<P>) -> bool) -> Option<Turn<P>> {
        let mut jobs = self.lock();
        let runs = jobs.entry(job.to_string()).or_default();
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
    pub(crate) fn with_new<R>(&self, job: &str, f: impl FnOnce(&mut Runs<P>) -> R) -> R { f(self.lock().entry(job.to_string()).or_default()) }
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
}
