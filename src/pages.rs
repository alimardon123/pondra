//! An answer's other pages (ADR-034, round 29). The console is sent an answer's first 10,000 rows
//! (`answer::typed`), and the answer is kept here a while, under the id it is sent with, so its
//! other pages, and a download of every row, come from it: the same rows, in the same order,
//! without running it again.
//! Answers are kept within `PONDRA_PAGES_MB` (256) in all, for 20 minutes after they were last
//! read, the least lately read going first. A page of one no longer kept answers 410: the console
//! then runs the query again for that page.
//! Only whoever asked for an answer reads its pages: the id is a key to nothing else (S31), and
//! another's request for it answers 410 as if it were gone.
//! They are the state of the lake the answer came from (`Pages`, `lake_state.rs`): a page of it is asked of that lake's node.
//!
//! A Flight ticket's answer is held here too (`hold`, `take`; redesign step 13-6): a script's or CALL's answer, run when
//! its flight was asked for and read once by its ticket within `TICKET_FOR`. It is not a cache: what it holds counts in
//! the query memory while it waits (a reservation of the pool's, `query::kept_memory`), never given back under pressure,
//! since nothing could make it again for the ticket. Only whoever asked for it reads it, as a page: another's ticket
//! finds it gone and leaves it be.
use crate::ledger::ByteLru;
use crate::rights::Scope;
use crate::store::Lake;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use crate::clock::Instant;
use std::time::Duration;

struct Kept {
    holder: String, // (who asked: `Scope::holder`)
    batches: Vec<RecordBatch>,
    used: Instant,
}

/// A ticket's answer (`hold`): who asked for it, its rows, when it was held, and the query memory they hold until read.
struct Ticket {
    holder: String,
    batches: Vec<RecordBatch>,
    at: Instant,
    _memory: MemoryReservation,
}

/// The answers a lake kept for their pages, by id, each charged its rows' memory: the lake's state (`Lake::state`), on its
/// line as `cache_bytes{cache="pages"}`; and the answers held for a Flight ticket, by id, in the query memory. Each answer
/// keeps who asked for it (its holder), which is what it is checked against, never who is asking now.
pub struct Pages(Mutex<ByteLru<String, Kept>>, Mutex<HashMap<String, Ticket>>);

impl crate::lake_state::LakeState for Pages {
    const NAME: &'static str = "pages";
    const ABOUT: &'static str = "answers the console was sent, kept a while for their later pages and downloads, each with who asked for it";

    fn make() -> Self { Pages(Mutex::new(ByteLru::new(budget())), Mutex::default()) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Pages {
    fn held(&self) -> usize { self.0.lock().unwrap_or_else(|e| e.into_inner()).bytes() }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::give_back_from(&self.0, |c| c, bytes) }

    fn gives_back(&self) -> bool { true }

    /// Inside the whole line, unless `PONDRA_PAGES_MB` gives them a budget of their own.
    fn inside(&self) -> bool { crate::env::get("PONDRA_PAGES_MB").is_none() }
}

const IDLE: Duration = Duration::from_secs(20 * 60);

/// How long a ticket's answer waits for its ticket to read it.
const TICKET_FOR: Duration = Duration::from_secs(600);

fn budget() -> usize { crate::env::value::<usize>("PONDRA_PAGES_MB") << 20 }

/// Keep an answer of `lake`'s: its id, or none when it alone is bigger than the budget, or its node ends with its
/// statement (`pondra sql`'s guest: nobody could come back to it for a page, so an `agent` answer names no `pages`).
pub fn keep(lake: &Lake, scope: &Scope, batches: &[RecordBatch]) -> Option<String> {
    let (bytes, budget) = (batches.iter().map(|b| b.get_array_memory_size()).sum::<usize>(), budget());
    if bytes > budget || lake.node.life.one_off() {
        return None;
    }
    let id = uuid::Uuid::new_v4().simple().to_string(); // (random: an id is known only to whoever was sent the answer)
    let holder = scope.holder();
    let pages = lake.state::<Pages>().ok()?;
    let mut kept = pages.0.lock().unwrap();
    let mut left = kept.retain(|_, k| k.used.elapsed() < IDLE);
    left.extend(kept.set_most(budget));
    left.extend(kept.put(id.clone(), Kept { holder, batches: batches.to_vec(), used: Instant::now() }, bytes));
    drop(kept); // (what left is let go of outside the lock)
    Some(id)
}

/// Rows `from..from + n` of an answer `lake` kept (read now, so it is kept the longest), or none if it's gone,
/// or was asked for by someone other than `scope` is for.
pub fn page(lake: &Lake, scope: &Scope, id: &str, from: usize, n: usize) -> Option<Vec<RecordBatch>> {
    let who = scope.holder();
    let pages = lake.state::<Pages>().ok()?;
    let mut kept = pages.0.lock().unwrap();
    if !kept.peek(id).is_some_and(|k| k.holder == who && k.used.elapsed() < IDLE) {
        return None; // (another's answer is left as it is: as if gone)
    }
    let k = kept.get_mut(id)?;
    k.used = Instant::now();
    let (mut skip, mut left) = (from, n);
    let mut out: Vec<RecordBatch> = k.batches.first().map(|b| b.slice(0, 0)).into_iter().collect(); // (the columns, even past the end)
    for b in &k.batches {
        if left == 0 {
            break;
        }
        if skip >= b.num_rows() {
            skip -= b.num_rows();
            continue;
        }
        let take = left.min(b.num_rows() - skip);
        out.push(b.slice(skip, take));
        (skip, left) = (0, left - take);
    }
    Some(out)
}

/// Hold `batches`, a statement's whole answer, for one read by a Flight ticket (`take`): its id, or the error a query too
/// big for the memory left gets. The rows count in `pool` until they are read or expire.
pub fn hold(lake: &Lake, scope: &Scope, batches: Vec<RecordBatch>, pool: &Arc<dyn MemoryPool>) -> anyhow::Result<String> {
    let pages = lake.state::<Pages>()?;
    sweep(&pages);
    // (a read token's script could hold answers that no ticket reads: counted here, they are bounded by the query memory)
    let memory = crate::query::kept_memory(pool, &batches).ok_or_else(|| crate::query::too_big(pool))?;
    let id = uuid::Uuid::new_v4().simple().to_string(); // (random: an id is known only to whoever was sent the ticket)
    let ticket = Ticket { holder: scope.holder(), batches, at: Instant::now(), _memory: memory };
    pages.1.lock().unwrap().insert(id.clone(), ticket);
    Ok(id)
}

/// The answer `hold` held under `id`, taken: read once, its memory let go as it is. None if it is gone, expired, or was
/// asked for by someone else (whose answer is left as it is).
pub fn take(lake: &Lake, scope: &Scope, id: &str) -> Option<Vec<RecordBatch>> {
    let pages = lake.state::<Pages>().ok()?;
    let mut held = pages.1.lock().unwrap();
    if !held.get(id).is_some_and(|k| k.holder == scope.holder() && k.at.elapsed() < TICKET_FOR) {
        return None;
    }
    held.remove(id).map(|k| k.batches)
}

/// Lets go of the tickets' answers that expired, and of their memory: every Flight call that runs work does
/// (`flight::worked`), and every `hold`.
pub fn expire(lake: &Lake) {
    if let Ok(pages) = lake.state::<Pages>() {
        sweep(&pages);
    }
}

fn sweep(pages: &Pages) {
    let gone: Vec<Ticket> = {
        let mut held = pages.1.lock().unwrap();
        let ids: Vec<String> = held.iter().filter(|(_, k)| k.at.elapsed() >= TICKET_FOR).map(|(id, _)| id.clone()).collect();
        ids.iter().filter_map(|id| held.remove(id)).collect()
    };
    drop(gone); // (their memory let go outside the lock)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use std::sync::Arc;

    fn batch(from: i64, n: i64) -> RecordBatch { RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from_iter_values(from..from + n)) as ArrayRef)]).unwrap() }
    fn xs(bs: &[RecordBatch]) -> Vec<i64> { bs.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect() }

    async fn lake() -> Arc<Lake> {
        Lake::open(&format!("memory://pages-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory")
    }

    #[tokio::test]
    async fn pages_across_batches() {
        let (lake, me) = (lake().await, Scope::everything());
        let id = keep(&lake, &me, &[batch(0, 5), batch(5, 5), batch(10, 3)]).unwrap();
        assert_eq!(xs(&page(&lake, &me, &id, 0, 4).unwrap()), vec![0, 1, 2, 3]);
        assert_eq!(xs(&page(&lake, &me, &id, 4, 4).unwrap()), vec![4, 5, 6, 7]);
        assert_eq!(xs(&page(&lake, &me, &id, 12, 4).unwrap()), vec![12]);
        let past = page(&lake, &me, &id, 20, 4).unwrap();
        assert_eq!((past[0].num_columns(), xs(&past).len()), (1, 0)); // (its columns, no rows)
        assert!(page(&lake, &me, "gone", 0, 4).is_none());
        let other = super::tests::lake().await;
        assert!(page(&other, &me, &id, 0, 4).is_none(), "another lake's answer is none of this one's");
    }

    #[tokio::test]
    async fn only_whoever_asked_reads_pages() {
        use crate::auth::{Principal, Role, WHO};
        let (lake, reader, ann) = (lake().await, Principal::of(Role::Read).scope, Principal { name: "ann".into(), door: "http", ..Principal::of(Role::Read) }.asking().scope);
        let id = keep(&lake, &reader, &[batch(0, 3)]).unwrap();
        assert!(page(&lake, &Principal::of(Role::Read).reading().scope, &id, 0, 3).is_some()); // (the same asker, at a door that reads only too)
        assert!(page(&lake, &Principal::of(Role::Admin).scope, &id, 0, 3).is_none()); // (another's: as if gone)
        assert!(page(&lake, &ann, &id, 0, 3).is_none() && page(&lake, &Principal::token(Role::Read).scope, &id, 0, 3).is_none()); // (another name; whoever runs the nodes)
        assert!(page(&lake, &Scope::everything(), &id, 0, 3).is_none()); // (the node's own work is no asker of it)
        // (whose it is comes from the scope given, not the task's caller: a door's answer kept as it runs work under another)
        assert!(WHO.sync_scope(Principal::of(Role::Admin), || page(&lake, &reader, &id, 0, 3)).is_some());
    }

    /// A ticket's answer is read once, only by whoever asked for it, and holds its memory in the pool until then.
    #[tokio::test]
    async fn a_ticket_s_answer_is_read_once_by_whoever_asked() {
        use crate::auth::{Principal, Role, WHO};
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let lake = lake().await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let (reader, admin) = (Principal::of(Role::Read).scope, Principal::of(Role::Admin).scope);
        let id = WHO.sync_scope(Principal::of(Role::Admin), || hold(&lake, &reader, vec![batch(0, 3)], &pool)).unwrap(); // (the scope's, not the task's caller's)
        assert!(pool.reserved() > 0, "held in the query memory");
        assert!(take(&lake, &admin, &id).is_none(), "another's ticket finds it gone");
        assert_eq!(xs(&take(&lake, &reader, &id).unwrap()), vec![0, 1, 2]);
        assert_eq!(pool.reserved(), 0, "its memory goes as it is read");
        assert!(take(&lake, &reader, &id).is_none(), "read once");
        assert!(hold(&lake, &reader, vec![batch(0, 1 << 20)], &pool).is_err(), "an answer past the query memory isn't held");
        assert!(page(&lake, &reader, &id, 0, 3).is_none() && take(&lake, &reader, "gone").is_none());
    }
}
