//! What a sim member's calls meet (redesign step 3, piece 3d: l7-wip/step3-sim-plan.md): seeded dice, and for each kind
//! of call (to the bucket, or to another member) the chance that it fails, that it is done and its answer lost, and how slow it may be. A member
//! can also be frozen (its calls wait until it is thawed: the sim's SIGSTOP), cut off (its calls fail at once), or stopped
//! at a named point (`store::maybe_crash`'s points, the harness's `PONDRA_CRASH`). Each fault met is written down, so a
//! failing seed says what it met.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// A kind of call to the bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    /// A read of an object, or of its head.
    Get,
    /// A write that may replace what is there (a put, an upload's part or its end, a copy over).
    Put,
    /// A write that only makes what isn't there (a put or a copy `if not exists`): a term's claim.
    Create,
    /// A listing.
    List,
    /// A delete.
    Delete,
    /// A call to another member, as it leaves this one or reaches it (`net.rs`).
    Call,
}

impl Op {
    /// Every kind.
    pub const ALL: [Op; 6] = [Op::Get, Op::Put, Op::Create, Op::List, Op::Delete, Op::Call];
}

/// What may happen to one kind of call: each chance between 0 and 1.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Odds {
    /// It fails before it reaches the bucket.
    pub fail: f64,
    /// It reaches the bucket, which does it, and its answer is lost: the caller sees it fail.
    pub lost: f64,
    /// It waits up to this long before it goes (any time from none to this, as the dice say).
    pub slow: Duration,
}

/// What a call meets, once it may go (`Faults::meet`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It goes, and its answer comes back.
    Go,
    /// It fails before it reaches the bucket.
    Fail,
    /// It goes, and its answer is lost.
    Lose,
}

/// One member's faults.
pub struct Faults {
    dice: Mutex<Dice>,
    odds: Mutex<HashMap<Op, Odds>>,
    /// Its calls wait while this says so.
    frozen: tokio::sync::watch::Sender<bool>,
    /// What is sent to it stands still on the way while this says so (`hold`).
    held: tokio::sync::watch::Sender<bool>,
    /// Its calls fail at once.
    cut: AtomicBool,
    /// The points it stops at, each with its chance.
    points: Mutex<HashMap<String, f64>>,
    /// The points it freezes at, the first time it passes each (`freeze_at`).
    freezes: Mutex<Vec<String>>,
    /// What it met, in order.
    met: Mutex<Vec<String>>,
    /// The next call or create at this path goes, and its answer is lost (`lose_answer`).
    lost_path: Mutex<Option<String>>,
    /// How far away its bucket is: each call to it waits this long before it goes (`far`).
    far: Mutex<Duration>,
    /// Each call to the far bucket, with when it went: what a chain is made of (`trips`).
    trips: Mutex<Vec<(crate::clock::Instant, String)>>,
    /// How far its machine's clock reads from the sim's, in ms (`clock_off`).
    clock_off_ms: std::sync::atomic::AtomicI64,
    /// The release it says it runs, when not the build's (`say_release`).
    release: Mutex<Option<String>>,
    /// The facts it reports on its beat, when not this process's (`say_reported`).
    reported: Mutex<Option<Vec<crate::needs::Need>>>,
    /// A shuffle it coordinates keeps its pieces in the store (`keep_pieces_in_store`).
    pieces_in_store: std::sync::atomic::AtomicBool,
    /// A shuffle it coordinates runs its steps one after another (`step_shuffles`).
    shuffles_stepped: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for Faults {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Faults") }
}

impl Faults {
    /// A member's faults, its dice thrown from `seed`: none until set.
    pub fn new(seed: u64) -> Arc<Faults> {
        Arc::new(Faults {
            dice: Mutex::new(Dice(seed)),
            odds: Default::default(),
            frozen: tokio::sync::watch::Sender::new(false),
            held: tokio::sync::watch::Sender::new(false),
            cut: AtomicBool::new(false),
            points: Default::default(),
            freezes: Default::default(),
            met: Default::default(),
            lost_path: Default::default(),
            far: Default::default(),
            trips: Default::default(),
            clock_off_ms: Default::default(),
            release: Default::default(),
            reported: Default::default(),
            pieces_in_store: Default::default(),
            shuffles_stepped: Default::default(),
        })
    }

    /// Calls of kind `op` meet `odds` from now on.
    pub fn set(&self, op: Op, odds: Odds) { lock(&self.odds).insert(op, odds); }

    /// The answer of its next call to a member at `path` is lost: the call does what it asks there. So is that of its next create of an
    /// object of the bucket whose path ends so.
    pub fn lose_answer(&self, path: &str) { *lock(&self.lost_path) = Some(path.to_string()); }

    /// Is the answer `lose_answer` named still to be lost: no call has gone to its path since?
    pub fn losing(&self) -> bool { lock(&self.lost_path).is_some() }

    /// Every kind of call meets `odds` from now on.
    pub fn everywhere(&self, odds: Odds) { Op::ALL.iter().for_each(|op| self.set(*op, odds)); }

    /// Each call to the bucket waits `trip` before it goes, from now on: a bucket one round trip of `trip` away. With
    /// nothing else slow, a wait on the sim's clock divided by `trip` is how many calls it waited on one after another.
    pub fn far(&self, trip: Duration) { *lock(&self.far) = trip; }

    /// Its machine's clock reads `by` ms off the sim's (behind when negative), from its next start on: what it stamps its
    /// catalog's ticks with, and what it sets the bucket's stamps against (`NodeState::wall_us`).
    pub fn clock_off(&self, by: i64) { self.clock_off_ms.store(by, SeqCst); }

    /// How far its machine's clock reads off the sim's, in ms (`clock_off`).
    pub fn clock_off_ms(&self) -> i64 { self.clock_off_ms.load(SeqCst) }

    /// It says it runs release `r`, from its next start on: a member of a rolling upgrade, which makes another release's
    /// plans (`NodeState::release`).
    pub fn say_release(&self, r: &str) { *lock(&self.release) = Some(r.into()); }

    /// It reports the facts `facts` on its beat, from its next start on, as a member whose process has them (`NodeState::reported`):
    /// a member started without `--python` that the others' statements must not spread a Python function over.
    pub fn say_reported(&self, facts: &[crate::needs::Need]) { *lock(&self.reported) = Some(facts.to_vec()); }

    /// The facts it reports, when set (`say_reported`).
    pub fn reported(&self) -> Option<Vec<crate::needs::Need>> { lock(&self.reported).clone() }

    /// From its next start, a shuffle this member coordinates keeps its pieces in the lake's store, not with the members
    /// that made them (`spmd::pieces::InStore`), so a test runs its shuffles both ways.
    pub fn keep_pieces_in_store(&self) { self.pieces_in_store.store(true, std::sync::atomic::Ordering::Relaxed); }

    /// Does a shuffle it coordinates keep its pieces in the store (`keep_pieces_in_store`)?
    pub fn pieces_in_store(&self) -> bool { self.pieces_in_store.load(std::sync::atomic::Ordering::Relaxed) }

    /// From its next start, a shuffle this member coordinates runs its steps one after another, each once every member
    /// answered the one before, never all at once (`spmd::Shuffle::streamed`), so a test runs its shuffles both ways.
    pub fn step_shuffles(&self) { self.shuffles_stepped.store(true, std::sync::atomic::Ordering::Relaxed); }

    /// Does a shuffle it coordinates run its steps one after another (`step_shuffles`)?
    pub fn shuffles_stepped(&self) -> bool { self.shuffles_stepped.load(std::sync::atomic::Ordering::Relaxed) }

    /// The release it says it runs, when set (`say_release`).
    pub fn release(&self) -> Option<String> { lock(&self.release).clone() }

    /// No call meets any fault from now on: no odds, nothing frozen or cut, no point to stop at, the bucket near.
    pub fn calm(&self) {
        *lock(&self.far) = Duration::ZERO;
        lock(&self.odds).clear();
        lock(&self.points).clear();
        lock(&self.freezes).clear();
        self.cut.store(false, SeqCst);
        self.frozen.send_replace(false);
        self.held.send_replace(false);
    }

    /// Its calls wait from now on, each where it is, until `thaw`.
    pub fn freeze(&self) { self.frozen.send_replace(true); }

    /// Its calls go on.
    pub fn thaw(&self) { self.frozen.send_replace(false); }

    /// Is it frozen now (`freeze`, `freeze_at`)?
    pub fn is_frozen(&self) -> bool { *self.frozen.borrow() }

    /// It freezes (`freeze`) the first time it passes `point` (`store::maybe_crash`'s names), as a process stopped there
    /// (SIGSTOP) would: its work goes on to its next call, which waits until `thaw`.
    pub fn freeze_at(&self, point: &str) { lock(&self.freezes).push(point.to_string()); }

    /// Does it freeze at `point` now? Then it is frozen, and the point is used up.
    pub fn freezes_at(&self, point: &str) -> bool {
        let mut freezes = lock(&self.freezes);
        let Some(i) = freezes.iter().position(|p| p == point) else { return false };
        freezes.remove(i);
        drop(freezes);
        self.note(format!("frozen at {point}"));
        self.freeze();
        true
    }

    /// Its calls fail at once from now on (`true`: cut off from the bucket), or go again (`false`).
    pub fn cut(&self, cut: bool) { self.cut.store(cut, SeqCst); }

    /// It stops at `point` (`store::maybe_crash`'s names), with chance `chance` each time it passes it.
    pub fn stop_at(&self, point: &str, chance: f64) { lock(&self.points).insert(point.to_string(), chance); }

    /// Does it stop at `point` this time?
    pub fn stops_at(&self, point: &str) -> bool {
        let Some(chance) = lock(&self.points).get(point).copied() else { return false };
        let stops = lock(&self.dice).chance(chance);
        if stops {
            self.note(format!("stopped at {point}"));
        }
        stops
    }

    /// What other members send it stands still on the way from now on, its leader's stream and the answers to its calls, until
    /// `hold(false)`: it answers its clients meanwhile by what it knows, as a node does whose stream is a moment late.
    pub fn hold(&self, held: bool) { self.held.send_replace(held); }

    /// Waits while what is sent to it stands still (`hold`): each piece of an answer to it does (`net`).
    pub async fn hears(&self) {
        let _ = self.held.subscribe().wait_for(|h| !h).await; // (the sender lives as long as these faults)
    }

    /// Waits while the member is frozen: what each piece of an answer to or from it meets too (`net`).
    pub async fn thawed(&self) {
        let _ = self.frozen.subscribe().wait_for(|f| !f).await; // (the sender lives as long as these faults)
    }

    /// What a call of kind `op` (to `what`) meets: it waits while the member is frozen, then as long as the dice say up to
    /// its odds' `slow`; then it goes, fails, or goes and loses its answer.
    pub async fn meet(&self, op: Op, what: &(dyn std::fmt::Display + Sync)) -> Verdict {
        self.thawed().await;
        if self.cut.load(SeqCst) {
            self.note(format!("{op:?} {what}: cut off"));
            return Verdict::Fail;
        }
        let far = *lock(&self.far);
        if op != Op::Call && !far.is_zero() {
            lock(&self.trips).push((crate::clock::now(), format!("{op:?} {what}")));
            tokio::time::sleep(far).await; // (its round trip to the bucket: `far`)
        }
        if matches!(op, Op::Call | Op::Create) && lock(&self.lost_path).take_if(|path| what.to_string().ends_with(path.as_str())).is_some() {
            self.note(format!("{op:?} {what}: {:?}", Verdict::Lose));
            return Verdict::Lose;
        }
        let Some(odds) = lock(&self.odds).get(&op).copied() else { return Verdict::Go };
        let (wait, verdict) = {
            let mut dice = lock(&self.dice);
            let wait = dice.upto(odds.slow);
            let verdict = if dice.chance(odds.fail) {
                Verdict::Fail
            } else if dice.chance(odds.lost) {
                Verdict::Lose
            } else {
                Verdict::Go
            };
            (wait, verdict)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        if verdict != Verdict::Go {
            self.note(format!("{op:?} {what}: {verdict:?}"));
        }
        verdict
    }

    /// What it met, in order.
    pub fn met(&self) -> Vec<String> { lock(&self.met).clone() }

    /// Its calls to the far bucket since `since` (`far`), each with how long after `since` it went: calls that went at
    /// the same moment went side by side.
    pub fn trips(&self, since: crate::clock::Instant) -> Vec<String> {
        lock(&self.trips).iter().filter(|(at, _)| *at >= since).map(|(at, call)| format!("{:>6} ms  {call}", at.duration_since(since).as_millis())).collect()
    }

    fn note(&self, what: String) { lock(&self.met).push(what); }
}

/// Dice from a seed: splitmix64, the same numbers for the same seed on every machine.
struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// True with chance `p`.
    fn chance(&mut self, p: f64) -> bool { p > 0.0 && ((self.next() >> 11) as f64 / (1u64 << 53) as f64) < p }

    /// A time from none to `most`.
    fn upto(&mut self, most: Duration) -> Duration {
        match most.as_micros() as u64 {
            0 => Duration::ZERO,
            m => Duration::from_micros(self.next() % (m + 1)),
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { m.lock().unwrap_or_else(PoisonError::into_inner) }

#[cfg(test)]
mod tests {
    use super::*;

    /// The same seed throws the same faults; a frozen member's call waits until it is thawed; a cut one's fails at once.
    #[tokio::test(start_paused = true)]
    async fn faults_are_seeded_and_a_frozen_call_waits_for_its_thaw() {
        let thrown = |seed| async move {
            let f = Faults::new(seed);
            f.everywhere(Odds { fail: 0.3, lost: 0.3, slow: Duration::from_millis(100) });
            let mut out = vec![];
            for _ in 0..50 {
                out.push(f.meet(Op::Put, &"x").await);
            }
            out
        };
        let (a, b, c) = (thrown(7).await, thrown(7).await, thrown(8).await);
        assert_eq!(a, b, "one seed, one throw");
        assert_ne!(a, c, "another seed, another throw");
        assert!(a.contains(&Verdict::Fail) && a.contains(&Verdict::Lose) && a.contains(&Verdict::Go));

        let f = Faults::new(1);
        f.freeze();
        let waiting = tokio::spawn({
            let f = f.clone();
            async move { f.meet(Op::Get, &"y").await }
        });
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!waiting.is_finished(), "a frozen member's call waits");
        f.thaw();
        assert_eq!(waiting.await.unwrap(), Verdict::Go);
        f.cut(true);
        assert_eq!(f.meet(Op::List, &"z").await, Verdict::Fail);
        assert!(f.met().iter().any(|m| m.contains("cut off")));
        f.calm();
        assert_eq!(f.meet(Op::List, &"z").await, Verdict::Go);
        f.stop_at("after_commit", 1.0);
        assert!(f.stops_at("after_commit") && !f.stops_at("after_seg_put"));
    }
}
