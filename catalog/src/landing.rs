//! A statement's commits on their way: what keeps whoever stops a statement (a cancel request, a timeout) from saying
//! "canceled" of what was written. Nothing takes back a commit once it is handed over (to the log, to the catalog, to the
//! leader, into another engine's table), so from then until its answer is in the statement isn't stopped: it is waited for,
//! and answers what it answers, as Postgres listens to neither once a commit begins. Between two commits of one statement
//! (a CREATE TABLE … AS, a script, a CALL) it is stopped as before its first, and says what it says there.
//!
//! What hands a commit over holds an [`UnderWay`] until the answer is in (`Sequencer::enqueue`, `Log::queued`,
//! `Catalog::write_with`, another engine's table's [`commit`], and a follower's [`post`] to its leader), and whoever stops a
//! statement runs it in [`unless`]. The wait ends as the commit's own does: with the store's last try, the log's end, or a dead leader's
//! connection (its keep-alive). A statement nobody can stop has no mark. A future dropped whole, its client's connection gone,
//! tells nobody anything.
//!
//! A mark is a count of the commits on their way and four words beside it, in one number, so none of them is read without the
//! others. `STOPPED`: a stop and a commit handed over on another thread never pass each other. `LANDED`: from a commit's answer
//! to its statement's there is work yet (a follower waits until it reads its own write, the audit log is written), and a stop
//! there would say "canceled" of what is in. `ENDED`: a RETURNING's rows may take their client an hour to read, with
//! nothing left to stop. `ASKED`: a stop that waits is heard where the statement goes on to its next commit (`goes_on`), not
//! where the next look happens to fall, and by the leader that works a commit out (`post`).
use crate::calls::{self, Call, Reply};
use crate::clock::Instant;
use crate::node_state::NodeState;
use anyhow::Result;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::Duration;
use tokio::sync::oneshot;

/// It was stopped: what may still run of it (a task of its own ends at its next poll) hands no commit over any more.
const STOPPED: u32 = 1 << 31;
/// A commit of it is in, and it hasn't gone on to another write since (`goes_on`).
const LANDED: u32 = 1 << 30;
/// It ended with that commit in (`ended`): its answer is all that is left, and nothing stops that.
const ENDED: u32 = 1 << 29;
/// Whoever stops it waits for a commit of it (`asked`).
const ASKED: u32 = 1 << 28;
/// How many of its commits are on their way.
const COUNT: u32 = ASKED - 1;

/// How long a statement whose commit is in is given to end by itself before it counts as one with more to do that doesn't say so
/// (`goes_on`), and is stopped there: as long as a follower waits for its own write (`write::seen_here`).
const MOMENT: Duration = Duration::from_secs(5);

/// How often a stop that waits looks again: only while one waits, so the commits wake nobody.
const LOOK: Duration = Duration::from_millis(10);

/// A statement's mark: how it stands (the bits above), as what runs of it and whoever stops it both see it.
#[derive(Default)]
pub struct Landing {
    at: AtomicU32,
    of: Option<Arc<Landing>>, // (the one it runs inside: a door's, which a cancel request stops, around a timeout's)
}

tokio::task_local! {
    /// The running statement's mark, where somebody may stop it.
    static THIS: Arc<Landing>;
}

fn this() -> Option<Arc<Landing>> { THIS.try_with(Arc::clone).ok() }

impl Landing {
    /// One inside the running statement's, where it has one: a commit on its way holds off whoever stops either.
    pub fn inside() -> Arc<Landing> { Arc::new(Landing { of: this(), ..Default::default() }) }

    /// The running statement's own mark, for the rest of it once its answer was handed over (`query::told`), which runs on as a
    /// work of its own: a commit of it that is in, or on its way, is that rest's still, whoever stops it. (Who waited to stop what
    /// ran before has its answer, and waits no more: `ASKED` would hold up the rest for nobody, `goes_on`.)
    pub fn rest() -> Arc<Landing> {
        let mark = this().unwrap_or_default();
        mark.at.fetch_and(!ASKED, SeqCst);
        mark
    }

    /// `kept`, as new, for the next statement: nothing is allocated, unless something of an earlier one still holds it (a
    /// stopped one's task that hasn't ended yet), which keeps it.
    pub fn next(kept: &mut Arc<Landing>) -> Arc<Landing> {
        match Arc::get_mut(kept) {
            Some(own) => *own = Landing::default(),
            None => *kept = Arc::default(),
        }
        kept.clone()
    }

    /// Does whoever stops it, or one it runs inside, wait for a commit of it?
    fn asked(&self) -> bool { self.all().any(|m| m.at.load(SeqCst) & ASKED != 0) }

    /// Ends once it is `asked`.
    async fn heard(&self) {
        while !self.asked() {
            tokio::time::sleep(LOOK * 10).await;
        }
    }

    /// It, and those it runs inside.
    fn all(&self) -> impl Iterator<Item = &Landing> { std::iter::successors(Some(self), |m| m.of.as_deref()) }

    /// Changes it and those it runs inside: a load alone where `to` leaves one as it is.
    fn set(&self, to: fn(u32) -> u32) {
        for m in self.all() {
            let _ = m.at.fetch_update(SeqCst, SeqCst, |at| Some(to(at)).filter(|new| *new != at)); // (an error: as it was)
        }
    }

    /// One more commit on its way, here and in those it runs inside. False, and none is, where one of them was stopped.
    fn more(&self) -> bool {
        let one = |at: u32| (at & STOPPED == 0).then_some(at + 1);
        if self.at.fetch_update(SeqCst, SeqCst, one).is_err() {
            return false;
        }
        let all = self.of.as_ref().is_none_or(|of| of.more());
        if !all {
            self.at.fetch_sub(1, SeqCst);
        }
        all
    }

    /// Is a commit of it on its way, or in and not gone on from: is it about to answer for one, whoever stops it?
    pub fn lands(&self) -> bool { self.at.load(SeqCst) & (COUNT | LANDED | ENDED) != 0 }

    /// Marks it stopped, as `may_stop` does, for who looks again soon and waits for nothing: false while it `lands`.
    pub fn stops(&self) -> bool {
        self.at.fetch_update(SeqCst, SeqCst, |at| (at & (COUNT | LANDED | ENDED) == 0).then_some(at | STOPPED)).is_ok()
    }

    /// Ends once the statement may be stopped, and marks it stopped: with no commit on its way, and none in that it is about to
    /// answer for.
    async fn may_stop(&self) {
        self.at.fetch_or(ASKED, SeqCst);
        let mut ending = None; // (since when it has had a commit in, and none on its way)
        loop {
            let at = self.at.load(SeqCst);
            let waits = at & (COUNT | ENDED) != 0 || at & LANDED != 0 && ending.get_or_insert_with(Instant::now).elapsed() < MOMENT;
            if !waits && self.at.compare_exchange(at, at | STOPPED, SeqCst, SeqCst).is_ok() {
                return;
            }
            tokio::time::sleep(LOOK).await;
        }
    }
}

/// `run`, a statement's work marked by `mark`, to its end; None where `stop` ended first and stopped it, which it does only
/// where no commit of it is on its way (`may_stop`): `run` is dropped then.
pub async fn unless<T>(mark: Arc<Landing>, run: impl Future<Output = T>, stop: impl Future<Output = ()>) -> Option<T> {
    let run = THIS.scope(mark.clone(), run);
    let stopped = async {
        stop.await;
        mark.may_stop().await
    };
    tokio::select! {
        biased; // (what ran to its end before it was told to stop did so)
        ran = run => Some(ran),
        () = tokio::task::coop::unconstrained(stopped) => None, // (heard beside work that never waits, as tokio's `timeout` is)
    }
}

/// `run`, marked by `mark`, which whoever may stop it asks (`unless`, where nobody waits for that).
pub fn within<F: Future>(mark: Arc<Landing>, run: F) -> impl Future<Output = F::Output> + use<F> { THIS.scope(mark, run) }

/// `f` with the running statement's mark, wherever it is polled: work a statement waits for in a task of its own, which has
/// none of its caller's scopes.
pub fn carried<F: Future>(f: F) -> impl Future<Output = F::Output> + use<F> {
    match this() {
        Some(mark) => futures::future::Either::Left(THIS.scope(mark, f)),
        None => futures::future::Either::Right(f),
    }
}

/// A commit of the running statement on its way, from just before it is handed over until its answer is in, when this is
/// dropped. Refused (57014) in what still runs of a statement that was stopped.
#[must_use]
pub struct UnderWay(Option<Arc<Landing>>);

pub fn under_way() -> Result<UnderWay> {
    match this() {
        Some(mark) if !mark.more() => Err(before_its_commit()),
        mark => Ok(UnderWay(mark)),
    }
}

/// Refused (57014) in what still runs of a statement that was stopped, as a commit of it is (`under_way`): for what a statement
/// leaves with a transaction, whose COMMIT is another's.
pub fn stands() -> Result<()> {
    let stopped = THIS.try_with(|m| m.all().any(|m| m.at.load(SeqCst) & STOPPED != 0)).unwrap_or(false);
    if stopped { Err(before_its_commit()) } else { Ok(()) }
}

fn before_its_commit() -> anyhow::Error { crate::codes::coded("57014", "canceling statement: it was stopped before its commit") }

/// Is `e` `under_way`'s refusal: a commit never handed over, as its statement was stopped before?
pub fn stopped(e: &anyhow::Error) -> bool { crate::codes::of(e) == "57014" }

impl UnderWay {
    /// Its commit is in.
    pub fn landed(self) { self.set(|at| at | LANDED) }

    /// Changes each of its statement's marks.
    fn set(&self, to: fn(u32) -> u32) { self.0.iter().for_each(|m| m.set(to)) }
}

impl Drop for UnderWay {
    fn drop(&mut self) { self.set(|at| at - 1) }
}

/// `put`, a commit made in one call (the next file of another engine's table, its catalog's commit), on its way until it says
/// whether it is in: false where another writer's came first.
pub async fn commit(put: impl Future<Output = Result<bool>>) -> Result<bool> {
    let way = under_way()?;
    let landed = put.await?;
    if landed {
        way.landed();
    }
    Ok(landed)
}

/// The answer to a commit handed over, as its receiver gives it, on its way until then (`way`; None: nothing its statement
/// answers for).
pub struct Answer<T> {
    rx: oneshot::Receiver<T>,
    way: Option<UnderWay>,
}

impl<T> Answer<T> {
    pub fn new(rx: oneshot::Receiver<T>, way: Option<UnderWay>) -> Answer<T> { Answer { rx, way } }
}

impl<T> Future for Answer<T> {
    type Output = Result<T, oneshot::error::RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let got = ready!(Pin::new(&mut self.rx).poll(cx));
        if let Some(way) = self.way.take().filter(|_| got.is_ok()) {
            way.landed();
        }
        Poll::Ready(got)
    }
}

/// The running statement goes on to another statement, or another write of its own: what landed before is no reason to wait, and
/// a stop that waited for it stops the statement here, between the two.
pub async fn goes_on() {
    let on = |m: &Arc<Landing>| {
        m.set(|at| at & !(LANDED | ENDED));
        m.asked()
    };
    if THIS.try_with(on).unwrap_or(false) {
        std::future::pending::<()>().await // (dropped by whoever waits: `unless`)
    }
}

/// Ends once whoever stops the running statement waits for a commit of it; never where nobody may. For a wait that comes after
/// its commit, which no stop takes back: the statement then says itself what it is that stands (`statement::durably`).
pub async fn asked() {
    match this() {
        Some(mark) => mark.heard().await,
        None => std::future::pending().await,
    }
}

/// The running statement ended well: with a commit of it in, whoever stops it now is too late, however long its client takes
/// to read what it answers.
pub fn ended() {
    let _ = THIS.try_with(|m| m.set(|at| if at & LANDED != 0 { at | ENDED } else { at }));
}

/// What runs now only reads on in the answer of a statement that ended before, with a commit of it in (a portal read in parts,
/// whose every Execute is marked anew): it stands as that one did (`ended`).
pub fn reads_on() {
    let _ = THIS.try_with(|m| m.set(|at| at | LANDED | ENDED));
}

/// The header a commit's post to its leader carries: a name of its own for it, by which a stop reaches it there (`post`).
pub const NAMED: &str = "x-pondra-named";

/// Sends `call`, a commit its leader works out and hands over (a change, a transaction's COMMIT, a flush), to `to`, and gives its
/// answer; it is on its way until then. Whether it was handed over yet only the leader can tell, so a stop that waits for it is
/// passed on to the leader (`tell`), which stops it as it would a statement of its own (`peers::named`): what it answers is then
/// the truth here too. Nothing more is sent for a statement nobody stops, but its name.
pub async fn post(node: &NodeState, to: &str, call: Call) -> Result<Reply> {
    let way = under_way()?;
    let Some(mark) = way.0.clone() else { return calls::call(node, to, call).await };
    let name = uuid::Uuid::new_v4().simple().to_string();
    let mut sent = std::pin::pin!(calls::call(node, to, call.header(NAMED, name.as_str())));
    let (reply, told) = tokio::select! {
        biased;
        reply = &mut sent => (reply?, false),
        told = tell(node, to, &mark, &name) => {
            if !told {
                drop(way); // (it can't be told: the statement is stopped here, whatever becomes of the post, as before)
                return sent.await;
            }
            (sent.await?, true)
        }
    };
    if reply.ok() {
        way.landed();
    } else if told && reply.sqlstate.as_deref() == Some("57014") {
        drop(way); // (stopped there with nothing written: whoever stops it here says so in its own words)
        std::future::pending::<()>().await;
    }
    Ok(reply)
}

/// Once whoever stops the statement marked `mark` waits, tells the leader at `to` to stop the post named `name`: true once it
/// heard it. False where it can't be told: a release from before this, or a sign-in that may not (a joined page's).
async fn tell(node: &NodeState, to: &str, mark: &Landing, name: &str) -> bool {
    mark.heard().await;
    loop {
        let call = Call::post(format!("/cluster/stop/{name}"), bytes::Bytes::new()).timeout(MOMENT);
        if let Ok(r) = calls::call(node, to, call).await {
            if matches!(r.status, 401 | 403 | 404) {
                return false;
            }
            if r.json().await.unwrap_or(false) {
                return true;
            }
        }
        // (the post isn't there yet, or its answer is on its way; where the leader answers nothing, the post's own error comes)
        tokio::time::sleep(LOOK * 10).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> tokio::time::Sleep { tokio::time::sleep(Duration::from_millis(n)) }

    /// A commit handed over as the log's are: its answer (its number, `n`) comes `after` ms later.
    async fn commit(n: u32, after: u64) -> Result<u32> {
        let (tx, rx) = oneshot::channel();
        let answer = Answer::new(rx, Some(under_way()?));
        tokio::spawn(async move {
            ms(after).await;
            let _ = tx.send(n);
        });
        Ok(answer.await?)
    }

    /// `run`, stopped 10 ms in.
    async fn stopped<T>(run: impl Future<Output = T>) -> Option<T> { unless(Arc::default(), run, ms(10)).await }

    /// A stop that comes while a commit is on its way answers what the commit answers; one before it ends the statement there,
    /// with nothing handed over; so does one that comes between two, which waits only for the first.
    #[tokio::test(start_paused = true)]
    async fn a_statement_isnt_stopped_while_a_commit_of_it_is_on_its_way() {
        assert_eq!(stopped(commit(1, 1_000)).await.unwrap().unwrap(), 1, "on its way: waited for, and answered");
        let handed = AtomicU32::new(0);
        let late = async {
            ms(50).await;
            handed.fetch_add(1, SeqCst);
            commit(2, 0).await
        };
        assert!(stopped(late).await.is_none(), "before it: stopped");
        assert_eq!(handed.load(SeqCst), 0);
        let two = async {
            commit(3, 1_000).await?;
            handed.fetch_add(1, SeqCst);
            goes_on().await; // (as a script's next statement does)
            handed.fetch_add(1, SeqCst); // (nothing of it runs, however soon it would hand its own over)
            commit(4, 0).await
        };
        assert!(stopped(two).await.is_none(), "between two: stopped once the first is in");
        assert_eq!(handed.load(SeqCst), 1);
    }

    /// What a statement waits for after its commit ends as soon as a stop waits for it, so that it says itself what stands; one
    /// nobody stops hears nothing.
    #[tokio::test(start_paused = true)]
    async fn a_wait_after_a_commit_hears_a_stop() {
        let t = Instant::now();
        let run = async {
            commit(1, 100).await?;
            tokio::select! {
                () = ms(600_000) => Ok("known"),
                () = asked() => anyhow::Ok("asked"),
            }
        };
        assert_eq!(stopped(run).await.expect("not stopped: its commit is in").unwrap(), "asked");
        assert!(t.elapsed() < MOMENT, "{:?}", t.elapsed());
        assert!(tokio::time::timeout(Duration::from_secs(60), asked()).await.is_err(), "no statement's");
    }

    /// A statement whose commit is in is given a moment to answer; once it ended, all the time its client takes to read. One
    /// that goes on past the moment has more to do, and is stopped.
    #[tokio::test(start_paused = true)]
    async fn a_statement_whose_commit_is_in_answers_it() {
        let then = |after: u64, ends: bool| async move {
            commit(1, 100).await?;
            if ends {
                ended();
            }
            ms(after).await;
            anyhow::Ok(())
        };
        assert!(stopped(then(2_000, false)).await.is_some(), "a follower waits for its own write");
        assert!(stopped(then(600_000, true)).await.is_some(), "ended: its client reads its rows");
        let t = Instant::now();
        assert!(stopped(then(600_000, false)).await.is_none(), "it goes on");
        assert!(t.elapsed() < MOMENT + Duration::from_secs(1), "{:?}", t.elapsed());
    }

    /// What still runs of a stopped statement, in a task of its own, hands no commit over; and a commit on its way holds off a
    /// timeout inside a cancel request's reach as it does the request.
    #[tokio::test(start_paused = true)]
    async fn a_stop_and_a_commit_never_pass_each_other() {
        let (tx, rx) = oneshot::channel();
        let run = async {
            tokio::spawn(carried(async move {
                ms(50).await;
                let _ = tx.send(under_way().map(drop).map_err(|e| crate::codes::of(&e).to_string()));
            }));
            ms(1_000).await;
        };
        assert!(stopped(run).await.is_none());
        assert_eq!(rx.await.unwrap(), Err("57014".to_string()));
        let timed = async { unless(Landing::inside(), commit(5, 1_000), ms(5)).await };
        assert_eq!(stopped(timed).await.flatten().unwrap().unwrap(), 5);
    }

    /// The rest of a statement whose answer was handed over, run as a work of its own, stands as the statement does: a stop that
    /// comes there says nothing of a write that is in, and one that waited before it holds up nothing of it.
    #[tokio::test(start_paused = true)]
    async fn the_rest_of_a_statement_stands_as_it_does() {
        let handed = |goes: bool| async move {
            commit(1, 100).await?;
            ended();
            let rest = async {
                ms(600_000).await;
                if goes {
                    goes_on().await;
                }
            };
            let stop = async { if goes { std::future::pending().await } else { ms(10).await } };
            anyhow::Ok(unless(Landing::rest(), rest, stop).await)
        };
        for goes in [false, true] {
            assert!(stopped(handed(goes)).await.expect("its commit is in").unwrap().is_some(), "{goes}");
        }
    }

    /// A door's mark is as new for each statement, and another one while something of a stopped one holds it.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_statements_mark_isnt_the_next_ones() {
        let mut kept = Arc::default();
        let first = Landing::next(&mut kept);
        assert!(unless(first.clone(), ms(1_000), ms(10)).await.is_none());
        let next = Landing::next(&mut kept);
        assert!(!Arc::ptr_eq(&first, &next), "the stopped one is held yet");
        assert!(THIS.scope(first, async { under_way().is_err() }).await);
        assert!(THIS.scope(next, async { under_way().is_ok() }).await);
        let was = Arc::as_ptr(&kept);
        assert_eq!(Arc::as_ptr(&Landing::next(&mut kept)), was, "let go: used again");
    }
}
