//! A node its host keeps in its process across restarts, until the host closes it (ADR-061 §5, §9): a library's
//! (`library::Opened`), and each database of a folder of lakes (`dbserver.rs`), several in one process. The node never
//! takes the process down: a restart halts it and starts it again in place, and a failure stops it and says why to every
//! request after, until it is closed. Its host reaches it through its doors while it runs (`Running`). A node whose member
//! claims a term, or finds a newer one led elsewhere, is followed by one started beside it that leads or follows from it, in
//! place (ADR-077 part 2): the old node retires once it answers.
use super::{Event, Held, Host, Node, Options, Restarting};
use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use crate::clock::Instant;
use tokio::sync::mpsc;

/// What a kept node is doing now.
#[derive(Clone, Debug, PartialEq)]
pub enum State {
    Starting,
    Running,
    /// Halted, about to start again: why.
    Restarting(String),
    /// Stopped, until opened again: why.
    Failed(String),
    Closed,
}

/// What a host reaches a kept node through while it runs: its router (`Node::router`), and its Postgres, Kafka and
/// Flight doors when its host hands it the connections and calls (`Node::pg`, `Node::kafka`, `Node::flight`).
#[derive(Clone)]
pub(crate) struct Running {
    pub(crate) router: axum::Router,
    pub(crate) pg: Option<Arc<crate::pg::Door>>,
    pub(crate) kafka: Option<Arc<crate::kafka::Door>>,
    pub(crate) flight: Option<crate::flight::Gate>,
    /// What it has left to do, asked before its host stops it for being idle (`dbserver.rs`).
    pub(crate) work: crate::idle::Work,
}

/// A kept node's doors, there while it runs.
pub(crate) type Slot = Arc<Mutex<Option<Running>>>;

/// Pauses between tries to start again; five restarts within a minute of each other is giving up.
const PAUSES: [f64; 5] = [0.5, 1.0, 2.0, 4.0, 8.0];

/// The node in place: what exec does to a process. Its tasks end, its state (its term's lock file,
/// whose file says "restarting", its Python workers) is let go, and its lake with it; nothing waits
/// on the bucket, and the term isn't given back: a fenced or cut-off node has nothing to make durable.
pub(crate) fn halt(held: &Held, node: Option<Node>) {
    held.abort_tasks();
    drop(node);
}

/// How a supervisor ended: its node closed (or its host let go of it), or it failed for good with why, and the program
/// ends with it (`pondra serve`, `cli.rs`). A library's supervisor never fails: its node stays failed until it is closed.
pub(crate) enum Ended {
    Closed,
    Failed(String),
}

/// Keeps the node `options` start until it is closed (`Event::Close`, or its host let go of), saying what it does in
/// `state` and holding its doors in `running` while it runs. The first start's outcome goes to `first`. A lake that moves
/// (a library's, whose lake may be in memory) is settled at its new place and the node started there. The program's host (`Host::ends`) also stops its
/// node when it is idle (`--idle-exit`), and a failure ends the program with why.
pub(crate) async fn supervise(options: Options, state: Arc<Mutex<State>>, running: Slot, told: super::Told, first: std::sync::mpsc::Sender<Result<(), String>>) -> Ended {
    supervised(options, state, running, told, first).await
}

/// `supervising`, with a panic that unwinds through it caught rather than taking its host down with it. A restart asked
/// from inside a stop (`store::fatal`'s fenced checkpoint, unwinding with `Restarting`) is the close when a close was
/// asked, and otherwise a restart in place, as exec ran the program again from anywhere: `supervising` again, on the
/// options it was given (a move it was making is not made). Any other panic is a failure of the node.
async fn supervised(mut options: Options, state: Arc<Mutex<State>>, running: Slot, mut told: super::Told, first: std::sync::mpsc::Sender<Result<(), String>>) -> Ended {
    let mut first = Some(first);
    let set = |s: State| *state.lock().unwrap_or_else(PoisonError::into_inner) = s;
    loop {
        let mut closing = false; // (set by `supervising` once a close is asked, before its stop)
        let p = match AssertUnwindSafe(supervising(options.clone(), state.clone(), running.clone(), &mut told, &mut first, &mut closing)).catch_unwind().await {
            Ok(ended) => return ended,
            Err(p) => p,
        };
        options.late = false; // (a node started again in place claims its term as it starts: the start it was sent back from was its first, ADR-105)
        running.lock().unwrap_or_else(PoisonError::into_inner).take(); // (no request reaches a node that stopped)
        let ending = Ending::of(closing, &state.lock().unwrap_or_else(PoisonError::into_inner));
        let why = match (p.downcast::<Restarting>(), ending) {
            (Ok(_), Ending::Closing) => {
                set(State::Closed); // (its term went with the stop that unwound: `Held`)
                return Ended::Closed;
            }
            (Ok(_), Ending::Failing(why)) => return failed_until_closed(&set, why, &mut told.events, first.take(), program_host(&options).is_some()).await,
            (Ok(r), Ending::No) => r.0,
            (Err(p), _) => {
                let why = crate::spawns::said(&*p);
                set(State::Failed(why.clone()));
                return Ended::Failed(why);
            }
        };
        eprintln!("restarting the node in place: {why}");
        set(State::Restarting(why));
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs_f64(PAUSES[0])) => {}
            e = told.events.recv() => if matches!(e, Some(Event::Close) | None) {
                set(State::Closed);
                return Ended::Closed;
            },
        }
    }
}

/// The program's host, if `options` are its (`Host::ends`): a failure ends the program, where a library's host stays.
fn program_host(options: &Options) -> Option<Host> { options.host.as_ref().filter(|h| h.ends()).cloned() }

/// What a stop that unwound out of `supervising` was ending when a restart unwound it (`Restarting`): a close
/// (`closing`), a failure (its state says so, set before the failure's stop), or nothing, and the restart is one in place.
/// A failure's stands: its ports were let go before that stop (`let_go`), so a restart in place came back with no Postgres,
/// Kafka or Flight door, and said nothing (audit 12-21 L7).
#[derive(Debug, PartialEq)]
enum Ending {
    Closing,
    Failing(String),
    No,
}

impl Ending {
    fn of(closing: bool, state: &State) -> Ending {
        match state {
            _ if closing => Ending::Closing,
            State::Failed(why) => Ending::Failing(why.clone()),
            _ => Ending::No,
        }
    }
}

async fn supervising(mut options: Options, state: Arc<Mutex<State>>, running: Slot, told: &mut super::Told, first: &mut Option<std::sync::mpsc::Sender<Result<(), String>>>, closing: &mut bool) -> Ended {
    let super::Told { events, moves } = told; // (its nodes': their failures, restarts and the close; their lakes' moves)
    let program = program_host(&options); // (the program's host: a failure ends the program)
    // (a final stop lets its host's ports go first, `let_go`, before its slow steps: a connection is refused once the running
    // node's accept loops end at its door's close, instead of waiting in the backlog of a node that won't start again; a
    // restart and a move keep them for the next start)
    let quiet = program.as_ref().map_or(Duration::ZERO, Host::idle_exit); // (`--idle-exit`: zero for never)
    // (the old node a start beside leads or follows from, and what the next start is handed by it: `Event::Beside`)
    let mut handing: Option<(Arc<super::run::Handover>, Retiring)> = None;
    // (its doors are there exactly while the node runs: a request at any other time is told why)
    let set = |s: State| {
        let mut r = running.lock().unwrap_or_else(PoisonError::into_inner);
        if s != State::Running {
            r.take();
        }
        *state.lock().unwrap_or_else(PoisonError::into_inner) = s;
    };
    let mut restarts: Vec<Instant> = vec![];
    'starts: loop {
        set(State::Starting);
        // (a start can be told to restart by a task it started, or unwind with `Restarting` itself)
        let held = Arc::new(Held::default()); // (this start's: a start dropped midway still ends what it started, `halt`)
        // (a start beside is handed the old node's log and lake, and its claim when it leads: `Event::Beside`, not a restart)
        let o = match &handing {
            Some((h, _)) => Options { handover: Some(h.clone()), ..options.clone() },
            None => options.clone(),
        };
        options.late = false; // (only this start may leave a lake the others lead to them: the next starts claim as they start, ADR-105)
        let start = AssertUnwindSafe(Node::open_in(o, held.clone())).catch_unwind();
        let why = tokio::select! {
            started = start => {
                if !matches!(started, Ok(Ok(_))) {
                    drop(handing.take()); // (a start beside that didn't lead or follow: the old node halts, and what follows is a start's failure, as before)
                }
                match started {
                    Ok(Ok(mut node)) => {
                        // (the start beside leads or follows: the old node retires now, beside it)
                        let mut retiring = handing.take().map(|(_, r)| Box::pin(retire(r)));
                        *running.lock().unwrap_or_else(PoisonError::into_inner) = Some(Running { router: node.router(), pg: node.pg(), kafka: node.kafka(), flight: node.flight(), work: node.work() });
                        set(State::Running);
                        if let Some(f) = first.take() {
                            let _ = f.send(Ok(()));
                        }
                        let since = Instant::now();
                        let mut idle = Box::pin(node.idle(quiet.as_secs_f64())); // (this node's uses, counted from its start)
                        let next = loop {
                            tokio::select! {
                                e = events.recv() => break e,
                                Some(m) = moves.recv() => {
                                    // The lake moves: its requests answered, the node stopped, its objects settled on the
                                    // target, and the node started there. A move is not a restart, so it is not counted.
                                    drained(&node, &mut retiring).await;
                                    drop(retiring.take()); // (a move stops every node of the lake: the one retiring halts first)
                                    set(State::Restarting(format!("moving the lake to {}", m.to)));
                                    node.stop().await;
                                    if close_queued(events) {
                                        set(State::Closed);
                                        return Ended::Closed;
                                    }
                                    if let Err(e) = crate::memory::settle(&m).await {
                                        // (the lake stays in memory: the node starts again on it, and says why in `/stats`)
                                        options.move_failed = Some(crate::memory::move_failed(&m.to, &e));
                                        continue 'starts;
                                    }
                                    (options.dir, options.move_failed) = (m.to, None);
                                    continue 'starts;
                                }
                                // (one retiring still answers what it runs, which this node doesn't count as its use)
                                _ = &mut idle, if retiring.is_none() => {
                                    eprintln!("nobody has used this node for {quiet:?} and it has nothing left to do: it stops (--idle-exit)");
                                    break Some(Event::Close)
                                }
                                // (the node's HTTP door ended: an error ends it as a failure, a clean end as a close)
                                served = node.serving() => match served {
                                    Err(e) => break Some(Event::Failed(format!("{e:#}"))),
                                    Ok(()) => {
                                        drop(retiring.take()); // (the one retiring halts first: this node is the one that serves)
                                        set(State::Closed);
                                        return Ended::Closed;
                                    }
                                },
                                () = async { retiring.as_mut().expect("polled only while there").await }, if retiring.is_some() => retiring = None,
                            }
                        };
                        match next {
                            Some(Event::Beside(beside)) => {
                                // The node's member claimed a term, or found one led elsewhere: the next start leads it or follows
                                // it beside this node, handed its replica log and lake, and its claim when it leads
                                // (`Node::handing_over`, which first stops this node taking connections). Not a restart: not counted.
                                let handed = Arc::new(node.handing_over(beside));
                                running.lock().unwrap_or_else(PoisonError::into_inner).take(); // (its doors are the next node's once it serves)
                                drop(retiring.take()); // (one retires at a time: an earlier one halts now)
                                handing = Some((handed, Retiring(held, Some(node))));
                                continue 'starts;
                            }
                            Some(Event::Restart(why)) => {
                                node.rejoining().await; // (its requests in flight answered first: the router stays till then, 11.11)
                                running.lock().unwrap_or_else(PoisonError::into_inner).take(); // (no request reaches a node being halted)
                                drop(retiring.take());
                                halt(&held, Some(node));
                                if since.elapsed() >= Duration::from_secs(60) {
                                    restarts.clear(); // (a node that served a minute starts the count again)
                                }
                                why
                            }
                            Some(Event::Failed(why)) => {
                                let_go(&mut options);
                                set(State::Failed(why.clone())); // (said at once: the stop may wait on the bucket; a restart it asks is this failure, `supervised`)
                                drop(retiring.take());
                                failed_stop(&held, node.stop()).await;
                                return failed_until_closed(&set, why, events, first.take(), program.is_some()).await;
                            }
                            Some(Event::Close) | None => {
                                let_go(&mut options);
                                *closing = true;
                                let t0 = crate::clock::Instant::now();
                                {
                                    // (a second close while the requests drain hurries it: the door and the rest stop at once)
                                    let drain = drained(&node, &mut retiring);
                                    tokio::pin!(drain);
                                    loop {
                                        tokio::select! {
                                            _ = &mut drain => break,
                                            // (anything else said while it drains is let go on purpose: the stop follows)
                                            e = events.recv() => if matches!(e, Some(Event::Close) | None) {
                                                node.hurry();
                                                break
                                            }
                                        }
                                    }
                                }
                                if crate::env::is_set("PONDRA_TRACE_START") {
                                    eprintln!("stop: drained {:.2} s", t0.elapsed().as_secs_f64());
                                }
                                running.lock().unwrap_or_else(PoisonError::into_inner).take();
                                node.stop().await;
                                drop(retiring.take());
                                set(State::Closed);
                                return Ended::Closed;
                            }
                        }
                    }
                    // (the first start failed, or no try will open it: a newer lake, a place a move didn't finish. Said at once in every
                    // form, with no retry: keys a bucket refuses, a name mistyped, a port taken)
                    Ok(Err(e)) if first.is_some() || e.downcast_ref::<crate::format::Newer>().is_some() || crate::memory_lake::torn(&e) => {
                        let_go(&mut options);
                        return failed_until_closed(&set, crate::codes::words(&e), events, first.take(), program.is_some()).await;
                    }
                    Ok(Err(e)) => crate::codes::words(&e), // (`Node::open` gave back what it took)
                    Err(p) => {
                        halt(&held, None);
                        match p.downcast::<Restarting>() {
                            Ok(r) => r.0,
                            Err(p) => {
                                let_go(&mut options);
                                return failed_until_closed(&set, crate::spawns::said(&*p), events, first.take(), program.is_some()).await;
                            }
                        }
                    }
                }
            },
            e = events.recv() => {
                drop(handing.take()); // (a start beside that is told anything: the old node halts, as the start gives up)
                match e {
                    Some(Event::Beside(crate::lifecycle::Beside::Lead(term))) => {
                        held.coming_back();
                        halt(&held, None);
                        format!("term {term} was claimed before the node served")
                    }
                    Some(Event::Beside(crate::lifecycle::Beside::Follow)) => {
                        halt(&held, None);
                        "a newer term was led elsewhere before the node served".to_string()
                    }
                    Some(Event::Restart(why)) => {
                        halt(&held, None); // (the start's future is dropped: what it took goes with its statics)
                        why
                    }
                    Some(Event::Failed(why)) => {
                        let_go(&mut options);
                        set(State::Failed(why.clone())); // (said at once, and a restart its stop asks is this failure: `supervised`)
                        failed_stop(&held, held.stop()).await;
                        return failed_until_closed(&set, why, events, first.take(), program.is_some()).await;
                    }
                    Some(Event::Close) | None => {
                        let_go(&mut options);
                        *closing = true;
                        held.stop().await; // (a leader gives back its term, so the next node leads at once)
                        set(State::Closed);
                        return Ended::Closed;
                    }
                }
            },
        };
        if close_queued(events) {
            set(State::Closed);
            return Ended::Closed;
        }
        restarts.retain(|t| t.elapsed() < Duration::from_secs(60));
        let pause = match PAUSES.get(restarts.len()) {
            Some(pause) => *pause,
            // (the program never gives up restarting, as exec didn't: it keeps the last pause)
            None if program.is_some() => PAUSES[PAUSES.len() - 1],
            None => {
                let_go(&mut options);
                return failed_until_closed(&set, format!("restarted {} times within a minute; the last time: {why}", PAUSES.len()), events, first.take(), false).await;
            }
        };
        restarts.push(Instant::now());
        match restarts.len() {
            1 => eprintln!("restarting the node in place: {why}"),
            n => eprintln!("restarting the node in place ({n} times within a minute): {why}"), // (a node that can't start says it loops)
        }
        set(State::Restarting(why));
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs_f64(pause)) => {}
            e = events.recv() => if matches!(e, Some(Event::Close) | None) {
                set(State::Closed);
                return Ended::Closed;
            },
        }
    }
}

/// A node retiring: the old node, which a node started beside it leads or follows from (ADR-077 part 2). Halted when this
/// goes, however that comes: its wait ended (`retire`), the start beside failed, or its host closed, restarted or moved,
/// or the sim killed the member (the supervisor's future dropped).
struct Retiring(Arc<Held>, Option<Node>);

impl Drop for Retiring {
    fn drop(&mut self) { halt(&self.0, self.1.take()) }
}

/// `r`'s node, once the node beside it serves: its running requests and spread parts answer, as long as they run and for
/// at most `PONDRA_FOLLOW_DRAIN_SECS` (`Node::retire`), then it halts as `r` goes. (`r` is the argument, so an unpolled
/// future still halts it as it drops.)
async fn retire(r: Retiring) {
    if let Some(n) = &r.1 {
        n.retire().await;
    }
}

/// Before a node stops: its requests in flight answer (`Node::drain`), and so do those the one `retiring` beside it still
/// runs, both within `PONDRA_DRAIN_SECS`. (Only the node that serves was waited for: a query begun before its leader
/// restarted was cut by a SIGTERM that let the one begun after it answer.)
async fn drained(node: &Node, retiring: &mut Option<std::pin::Pin<Box<impl std::future::Future<Output = ()>>>>) {
    let most = crate::env::secs("PONDRA_DRAIN_SECS");
    let old = async {
        let Some(r) = retiring.as_mut() else { return };
        match tokio::time::timeout(most, r).await {
            Ok(()) => *retiring = None,
            Err(_) => eprintln!("stopping with what the node before this one ran still running after {most:?} (PONDRA_DRAIN_SECS)"),
        }
    };
    futures::future::join(node.drain(), old).await;
}

/// Whether a close is queued: the same trouble said by several tasks at once is one restart, but a close still closes
/// (`supervising`). What else is queued is the stopped node's own, which the next one doesn't have.
fn close_queued(events: &mut mpsc::UnboundedReceiver<Event>) -> bool {
    let mut closed = false;
    while let Ok(e) = events.try_recv() {
        closed |= matches!(e, Event::Close);
    }
    closed
}

/// A failed node is stopped as it is said to be (`stop`: a leader gives back its term, so the next node leads at once), for
/// 30 s at most: a stop that takes longer is cut (`halt`), and the program ends with it.
async fn failed_stop(held: &Held, stop: impl std::future::Future<Output = ()>) {
    if tokio::time::timeout(Duration::from_secs(30), stop).await.is_err() {
        eprintln!("the node's stop took over 30 s: it ends now");
        halt(held, None);
    }
}

/// A final stop's or a failure's: the host's ports let go for every holder of the options (`Ports::let_go`), not only this
/// copy: `supervised` keeps one for a restart (audit 12-20 L6).
fn let_go(options: &mut Options) {
    if let Some(p) = options.ports.take() {
        p.let_go();
    }
}

/// Failed: said to whoever opened it, then kept until it is closed. The program's failure ends it at once (`ends`).
async fn failed_until_closed(set: &impl Fn(State), why: String, events: &mut mpsc::UnboundedReceiver<Event>, first: Option<std::sync::mpsc::Sender<Result<(), String>>>, ends: bool) -> Ended {
    set(State::Failed(why.clone()));
    if let Some(f) = first {
        let _ = f.send(Err(why.clone()));
    }
    if ends {
        return Ended::Failed(why);
    }
    while let Some(e) = events.recv().await {
        if matches!(e, Event::Close) {
            break;
        }
    }
    set(State::Closed);
    Ended::Closed
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A restart that unwinds a failure's stop is that failure, and one that unwinds a close's is the close: only a restart
    /// asked while the node ran starts it again in place (audit 12-21 L7: a failure came back with its ports let go).
    #[test]
    fn a_restart_unwinding_a_failures_stop_is_the_failure() {
        assert_eq!(Ending::of(false, &State::Failed("the compactor failed".into())), Ending::Failing("the compactor failed".into()));
        assert_eq!(Ending::of(true, &State::Failed("x".into())), Ending::Closing);
        assert_eq!(Ending::of(true, &State::Running), Ending::Closing);
        for s in [State::Running, State::Starting, State::Restarting("again".into())] {
            assert_eq!(Ending::of(false, &s), Ending::No, "{s:?}");
        }
    }
}
