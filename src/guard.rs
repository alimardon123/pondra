//! Spread a query only when it pays (ADR-020). A spread query moves rows between the nodes — each
//! shuffle step's exchanges, and what reaches the coordinator — so it pays only where that costs
//! less than the work the other nodes take on. In one data centre it does; between GitHub's
//! runners (17–54 ms apart, 50–150 MB/s) three nodes took twice as long as one, every shuffle
//! costing about 0.7 s plus 15 ms a MB.
//!
//! So before a query spreads, the node it came to weighs the two: the bytes its plan would move
//! (DataFusion's estimates at each exchange, compressed as they are on the wire) at the speed of
//! its slowest link to another node, plus a few round trips a step, against the time the query
//! would take here less a node's share of it — what it took here when last asked, else the bytes
//! of the tables it reads at the rate this node has been reading them. Links are measured
//! (`probe`), and so are those times (`ran_here`); until a query has run here, queries stay here.
//! Once a query has run here and spread twice, what each took decides (`ran_spread`): the model
//! only guesses until then. `?spread=1` spreads anyway.
use datafusion::physical_plan::ExecutionPlan;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};
use crate::clock::Instant;
use std::time::Duration;

/// A link to another node: round trip (s), bytes per second.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Link {
    pub rtt: f64,
    pub rate: f64,
}

/// Whether a query's choice is made to run it (`Run`: links probed, times and counts kept, decisions printed) or only said
/// (`Explain`: no link probed, nothing counted, nothing printed).
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Look { Run, Explain }

/// Why a query runs where it does: one reason's words (`Display`), kept in this one place.
#[derive(Clone, Debug, PartialEq)]
pub enum Why {
    // The app's checks (`App::here_only_why`)
    SpreadOff,
    Params,
    Sent,
    ListNow,
    TempTable,
    TempCall(String),
    Advisory,
    Secrets,
    Past,
    Changes,
    Parts,
    Txn,
    Settings,
    Variables,
    Pinned,
    Grants,
    CurrentPath,
    // The spread's checks (`spmd::ready`, `spmd::sliced`)
    OneNode,
    FasterHere,
    NotOneQuery,
    LocalFiles,
    NoAppendTable,
    TooSmall { table: String, files: usize, bytes: u64 },
    OtherRelease,
    NoOtherOffers,
    LinkUnmeasured,
    NotMeasuredYet,
    NotLearned,
    WouldntPay,
    NoSplit,
    RowsDontSplit,
    Failed(String),
    // Spreading, as the statement asked or as its times say
    Forced,
    Pays,
    FasterSpread,
    Shuffle,
}

impl std::fmt::Display for Why {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Why::SpreadOff => write!(f, "?spread=0"),
            Why::Params => write!(f, "typed parameters: the members are sent its text, which doesn't carry them"),
            Why::Sent => write!(f, "rows sent with the request, which only this node has"),
            Why::ListNow => write!(f, "it reads a list read now (pondra.metrics), gathered here from every member, or this node's settings (pondra.settings)"),
            Why::TempTable => write!(f, "it reads a temporary table or view of this session"),
            Why::TempCall(name) => write!(f, "it calls {name}, a temporary function of this session"),
            Why::Advisory => write!(f, "it calls an advisory lock's function: the locks are this session's, on this node"),
            Why::Secrets => write!(f, "the session holds temporary secrets, which only this node has"),
            Why::Past => write!(f, "it reads a table as it was"),
            Why::Changes => write!(f, "it reads a table's changes"),
            Why::Parts => write!(f, "it reads a materialized view's parts"),
            Why::Txn => write!(f, "the session's transaction is open"),
            Why::Settings => write!(f, "the session has settings of its own (SET)"),
            Why::Variables => write!(f, "it reads pondra.variables, the session's own"),
            Why::Pinned => write!(f, "it reads a Python table function, or calls an extension's function that reads files"),
            Why::Grants => write!(f, "its asker may read some tables only, checked where it is planned"),
            Why::CurrentPath => write!(f, "a view it reads says current_user or another current_* word, each reader's own"),
            Why::OneNode => write!(f, "one node"),
            Why::FasterHere => write!(f, "it ran both ways, and runs faster here"),
            Why::NotOneQuery => write!(f, "not a single query"),
            Why::LocalFiles => write!(f, "it reads files on this machine"),
            Why::NoAppendTable => write!(f, "no append table to slice"),
            Why::TooSmall { table, files, bytes } => write!(f, "{table} is too small ({files} files, {bytes} bytes)"),
            Why::OtherRelease => write!(f, "every other member runs another release"),
            Why::NoOtherOffers => write!(f, "no other live member offers what it needs"),
            Why::LinkUnmeasured => write!(f, "a node's link can't be measured"),
            Why::NotMeasuredYet => write!(f, "not measured yet: a link to a member is measured (8 MB) when a query may spread, and kept 10 minutes"),
            Why::NotLearned => write!(f, "not learned yet: it hasn't run here, and this node has no read rate yet"),
            Why::WouldntPay => write!(f, "it wouldn't pay"),
            Why::NoSplit => write!(f, "no split of its plan is correct, or pays"),
            Why::RowsDontSplit => write!(f, "its rows don't split over the nodes as they are"),
            Why::Failed(e) => write!(f, "its spread failed: {e}"),
            Why::Forced => write!(f, "?spread=1"),
            Why::Pays => write!(f, "it pays"),
            Why::FasterSpread => write!(f, "it ran both ways, and runs faster spread"),
            Why::Shuffle => write!(f, "a shuffle: its run plans each way (Ranged, Broadcast, Partitioned, Sliced) and weighs that"),
        }
    }
}

/// What `weigh` found for a query: the numbers `pays` decides by.
#[derive(Clone, Debug, PartialEq)]
pub struct Weighed {
    pub moved: u64,
    pub steps: usize,
    pub read: u64,
    pub nodes: usize,
    pub link: Link,
    pub given: bool,                     // the link given by PONDRA_LINK
    pub here: Option<f64>,               // seconds here; None: not learned
    pub learned: bool,                   // from its own runs here; else guessed from the read rate
    pub both: Option<(f64, f64, usize)>, // ran both ways: here, spread, spread runs
    pub cost: f64,
    pub saved: f64,
    pub pays: bool,
}

const PROBE: usize = 8 << 20; // bytes a link is measured with
const WIRE: f64 = 3.0; // Arrow as a shuffle sends it (ZSTD) is about a third of its size in memory
/// Round trips a shuffle step costs besides its bytes: its plan to every node, buckets written and
/// fetched from each, word of each node's end. Between GitHub's runners a step took about 0.7 s
/// at 17–54 ms apart, some 20 round trips; in one data centre that is a few milliseconds.
const ROUND_TRIPS: f64 = 20.0;

/// What a lake's node has seen of its links and its queries' times: whether spreading a query pays.
pub struct Seen {
    links: Mutex<HashMap<String, (Link, Instant)>>,
    here: Mutex<Option<f64>>, // bytes of tables read per second, one node
    took: Times,
    spread_took: Times,
    shuffled: Mutex<lru::LruCache<u64, ()>>, // (the queries that took a shuffle: `took_shuffle`)
}

impl Default for Seen {
    fn default() -> Self {
        Seen {
            links: Default::default(),
            here: Mutex::new(None),
            took: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(4096).unwrap())),
            spread_took: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(4096).unwrap())),
            shuffled: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(4096).unwrap())),
        }
    }
}

impl crate::lake_state::LakeState for Seen {
    const NAME: &'static str = "guard";
    const ABOUT: &'static str = "the links to the other nodes it measured and how long its queries took, here and spread";
    fn make() -> Self { Seen::default() }
}

/// The body of `GET /cluster/probe?bytes=n`: bytes that don't compress (a link's measure).
pub fn probe(bytes: usize) -> Vec<u8> {
    static NOISE: LazyLock<Vec<u8>> = LazyLock::new(|| {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        (0..PROBE).map(|_| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; x as u8 }).collect()
    });
    NOISE[..bytes.min(PROBE)].to_vec()
}

/// The slowest link from here to the other nodes (the longest round trip, the lowest rate): a
/// shuffle waits for it. Measured every 10 minutes, or given (`PONDRA_LINK=ms,MB/s`); None when a
/// node can't be measured.
pub async fn slowest(lake: &crate::store::Lake, nodes: &[String], me: &str) -> Option<Link> {
    if let Some(l) = given_link() {
        return Some(l); // (a network known, or one to pretend)
    }
    let links = futures::future::join_all(nodes.iter().filter(|n| *n != me).map(|n| link(lake, n))).await;
    fold(links.into_iter())
}

/// `slowest` as it is known now, for a query only said (`Look::Explain`): `PONDRA_LINK`, else the links measured in the
/// last ten minutes. None if one is not known. It never calls a member.
pub fn known_slowest(lake: &crate::store::Lake, nodes: &[String], me: &str) -> Option<Link> {
    if let Some(l) = given_link() {
        return Some(l);
    }
    let seen = lake.state::<Seen>().ok()?;
    fold(nodes.iter().filter(|n| *n != me).map(|n| cached(&seen, n)))
}

/// `PONDRA_LINK` (`ms,MB/s`) as a link, if it is set and reads.
fn given_link() -> Option<Link> {
    let (ms, mb) = crate::env::get("PONDRA_LINK").and_then(|v| Some((v.split_once(',')?.0.parse::<f64>().ok()?, v.split_once(',')?.1.parse::<f64>().ok()?)))?;
    Some(Link { rtt: ms / 1e3, rate: mb * 1e6 })
}

/// The slowest of some links: the longest round trip, the lowest rate. None if any is missing.
fn fold(links: impl Iterator<Item = Option<Link>>) -> Option<Link> {
    links.into_iter().try_fold(Link { rtt: 0.0, rate: f64::MAX }, |a, l| Some(Link { rtt: a.rtt.max(l?.rtt), rate: a.rate.min(l?.rate) }))
}

/// The link to `node` measured in the last ten minutes, if any.
fn cached(seen: &Seen, node: &str) -> Option<Link> {
    let links = seen.links.lock().unwrap();
    links.get(node).filter(|(_, at)| at.elapsed() < Duration::from_secs(600)).map(|(l, _)| *l)
}

async fn link(lake: &crate::store::Lake, node: &str) -> Option<Link> {
    let Ok(seen) = lake.state::<Seen>() else { return None };
    if let Some(l) = cached(&seen, node) {
        return Some(l);
    }
    let get = |bytes: usize| async move {
        let t = Instant::now();
        let r = crate::calls::call(&lake.node, node, crate::calls::Call::get(format!("/cluster/probe?bytes={bytes}")).timeout(Duration::from_secs(20))).await.ok()?;
        let got = r.bytes().await.ok()?.len();
        (got == bytes).then(|| t.elapsed().as_secs_f64())
    };
    let mut rtt = f64::MAX;
    for _ in 0..3 {
        rtt = rtt.min(get(0).await?);
    }
    let rate = PROBE as f64 / (get(PROBE).await? - rtt).max(1e-4);
    let l = Link { rtt, rate };
    seen.links.lock().unwrap().insert(node.to_string(), (l, Instant::now()));
    Some(l)
}

/// Query `sql`, which read tables of `bytes`, took `took` here: how long it takes (asked again),
/// and the rate queries go at on one node (anything else).
pub fn ran_here(lake: &crate::store::Lake, sql: &str, bytes: u64, took: Duration) {
    let Ok(seen) = lake.state::<Seen>() else { return };
    note(&seen.took, sql, took);
    if bytes < 1 << 20 {
        return; // (too small to say anything about the rate)
    }
    let rate = bytes as f64 / took.as_secs_f64();
    let mut here = seen.here.lock().unwrap();
    *here = Some(here.map_or(rate, |r| 0.7 * r + 0.3 * rate));
}

/// Query `sql` took `took` spread over the nodes.
pub fn ran_spread(lake: &crate::store::Lake, sql: &str, took: Duration) {
    let Ok(seen) = lake.state::<Seen>() else { return };
    note(&seen.spread_took, sql, took)
}

/// Query `sql` spread by a shuffle: its plan had no gather to split at (`spmd::query`).
pub fn took_shuffle(lake: &crate::store::Lake, sql: &str) {
    if let Ok(seen) = lake.state::<Seen>() {
        seen.shuffled.lock().unwrap().put(key(sql), ());
    }
}

/// Whether query `sql` spread by a shuffle before (`took_shuffle`): asked again, it shuffles without the plan that looks
/// for a gather first.
pub fn shuffles(lake: &crate::store::Lake, sql: &str) -> bool {
    lake.state::<Seen>().is_ok_and(|seen| seen.shuffled.lock().unwrap().contains(&key(sql)))
}

/// A query's last three times, one way. A busy machine makes a run slower, never faster, so the
/// best of them is what that way costs: one slow run doesn't turn the choice.
type Times = Mutex<lru::LruCache<u64, Vec<f64>>>;

fn note(times: &Times, sql: &str, took: Duration) {
    let mut all = times.lock().unwrap();
    let t = all.get_or_insert_mut(key(sql), Vec::new);
    t.push(took.as_secs_f64());
    if t.len() > 3 {
        t.remove(0);
    }
}

fn best(times: &Times, sql: &str) -> Option<f64> { times.lock().unwrap().get(&key(sql)).and_then(|t| t.iter().copied().reduce(f64::min)) }

/// The best of a query's spread times, and how many there are. A first spread run is the other
/// nodes' first sight of the query (their caches cold, the links just measured), so one alone
/// says spreading is slower only if a second agrees: one slow first run kept a query on one node
/// for good (the cluster bench's q1: 2.1 s spread the first time, 1.0 s after, so back to 2.4 s).
fn spread_runs(seen: &Seen, sql: &str) -> (Option<f64>, usize) {
    let mut all = seen.spread_took.lock().unwrap();
    all.get(&key(sql)).map_or((None, 0), |t| (t.iter().copied().reduce(f64::min), t.len()))
}

/// A query as the same query asked again (its comments and spacing aside): `/* … */` ones too, which a benchmark's
/// runs of one query mark each run with.
fn key(sql: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let (mut text, mut rest) = (String::with_capacity(sql.len()), sql);
    while let Some(at) = rest.find("/*") {
        text.push_str(&rest[..at]);
        text.push(' ');
        rest = rest[at + 2..].split_once("*/").map_or("", |(_, after)| after);
    }
    text.push_str(rest);
    let mut h = std::collections::hash_map::DefaultHasher::new();
    text.lines().map(|l| l.split("--").next().unwrap_or("")).flat_map(str::split_whitespace).for_each(|w| w.hash(&mut h));
    h.finish()
}

/// Whether query `sql` spread pays, where it ran both ways (`pays`' first answer); None where it hasn't yet.
pub fn settled(lake: &crate::store::Lake, sql: &str) -> Option<bool> {
    let seen = lake.state::<Seen>().ok()?;
    match (best(&seen.took, sql), spread_runs(&seen, sql), crate::env::is_set("PONDRA_LINK")) {
        (Some(here), (Some(spread), runs), false) if spread < here || runs >= 2 => Some(spread < here),
        _ => None,
    }
}

/// Does spreading query `sql` pay: moving `moved` bytes (as they are in memory) in `steps` steps
/// over `link`, to share out a query over tables of `bytes` among `n` nodes? No if nothing has run
/// here yet.
pub fn pays(lake: &crate::store::Lake, sql: &str, link: Link, moved: u64, steps: usize, bytes: u64, n: usize) -> bool {
    let w = weigh(lake, sql, link, moved, steps, bytes, n);
    if crate::env::is_set("PONDRA_DEBUG_SPREAD") {
        match (&w.both, w.here) {
            (Some((here, spread, runs)), _) => eprintln!("spread: ran both ways, here {here:.3}s, spread {spread:.3}s ({runs} runs)"),
            (None, Some(here)) => {
                let (saved, cost) = (w.saved, w.cost);
                eprintln!("spread: here ~{here:.3}s, spread saves ~{saved:.3}s, costs ~{cost:.3}s ({:.1} MB in {steps} steps; {link:?})", moved as f64 / 1e6);
            }
            (None, None) => {}
        }
    }
    w.pays
}

/// What `pays` weighs for query `sql`: moving `moved` bytes in `steps` steps over `link`, to share out a query over tables
/// of `bytes` among `n` nodes. Prints nothing; `Weighed::pays` is `pays`' answer.
pub fn weigh(lake: &crate::store::Lake, sql: &str, link: Link, moved: u64, steps: usize, bytes: u64, n: usize) -> Weighed {
    let mut w = Weighed { moved, steps, read: bytes, nodes: n, link, given: crate::env::is_set("PONDRA_LINK"), here: None, learned: false, both: None, cost: 0.0, saved: 0.0, pays: false };
    let Ok(seen) = lake.state::<Seen>() else { return w };
    let known = best(&seen.took, sql);
    w.learned = known.is_some();
    let model_too = !w.given; // (a network pretended: the model alone)
    if let (Some(here), (Some(spread), runs), true) = (known, spread_runs(&seen, sql), model_too) {
        if spread < here || runs >= 2 {
            w.here = Some(here);
            w.both = Some((here, spread, runs));
            w.pays = spread < here; // (it ran both ways: no need to guess)
            return w;
        }
    }
    let Some(here) = known.or_else(|| seen.here.lock().unwrap().map(|rate| bytes as f64 / rate)) else { return w };
    let saved = here * (1.0 - 1.0 / n as f64);
    let cost = link.rtt * (2.0 + ROUND_TRIPS * steps as f64) + moved as f64 / WIRE / link.rate;
    w.here = Some(here);
    w.saved = saved;
    w.cost = cost;
    w.pays = cost < saved;
    w
}

/// Where a query runs, and why (`Choice`'s `place`): here, or spread over `n` nodes (`Maybe`: if its run finds it pays).
#[derive(Clone, Debug, PartialEq)]
pub enum Place { Here, Spread(usize), Maybe(usize) }

/// One stage of a spread query: what runs where, what it does, and where its rows go.
#[derive(Clone, Debug, PartialEq)]
pub struct Stage { pub runs: String, pub does: String, pub to: String }

/// A query's place, with the reason and the numbers behind it, and its stages when it spreads (`App::choice`).
#[derive(Clone, Debug, PartialEq)]
pub struct Choice { pub place: Place, pub why: Why, pub weighed: Option<Weighed>, pub stages: Vec<Stage> }

impl Choice {
    /// A query that stays here, for `why`.
    pub fn here(why: Why) -> Choice { Choice { place: Place::Here, why, weighed: None, stages: vec![] } }

    /// The rows a plain EXPLAIN adds after DataFusion's: `where`, then `guard` (when it weighed), then `stage n` (not when here).
    pub fn rows(&self) -> Vec<(String, String)> {
        let place = match &self.place {
            Place::Here => format!("here: {}", self.why),
            Place::Spread(n) => format!("spread over {n} nodes: {}", self.why),
            Place::Maybe(n) => format!("spread over {n} nodes if its run finds it pays: {}", self.why),
        };
        let mut rows = vec![("where".to_string(), place)];
        if let Some(w) = &self.weighed {
            rows.push(("guard".to_string(), guard_words(w)));
        }
        if self.place != Place::Here {
            for (i, s) in self.stages.iter().enumerate() {
                rows.push((format!("stage {}", i + 1), format!("runs: {}\ndoes: {}\nrows to: {}", s.runs, s.does, s.to)));
            }
        }
        rows
    }
}

/// The `guard` row's words: the link, then what the numbers say (`Weighed`).
fn guard_words(w: &Weighed) -> String {
    let mut out = format!(
        "moves {:.1} MB in {} steps over its slowest link ({:.1} ms, {:.0} MB/s, {})",
        w.moved as f64 / 1e6,
        w.steps,
        w.link.rtt * 1e3,
        w.link.rate / 1e6,
        if w.given { "given by PONDRA_LINK" } else { "measured" }
    );
    if w.both.is_none() && w.here.is_some() {
        out.push_str(&format!(": ~{:.3} s", w.cost));
    }
    out.push('\n');
    match (w.both, w.here) {
        (Some((here, spread, runs)), _) => out.push_str(&format!("ran both ways: here {here:.3} s, spread {spread:.3} s ({runs} spread runs): that decides, not the model")),
        (None, Some(here)) => {
            let known = match w.learned {
                true => "learned: its own runs here".to_string(),
                false => format!("guessed: {:.1} MB at this node's read rate", w.read as f64 / 1e6),
            };
            let verdict = if w.pays { "so it pays" } else { "so it wouldn't pay" };
            out.push_str(&format!("here ~{here:.3} s ({known}), a node's share ~{:.3} s: spreading saves ~{:.3} s, {verdict}", here / w.nodes as f64, w.saved));
        }
        (None, None) => out.push_str("here: not learned yet"),
    }
    out
}

/// What `plan` puts out, in bytes, as DataFusion estimates it (rows × a row's width where it knows
/// only the rows); None if it doesn't know.
pub fn bytes_out(plan: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    let s = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new()).ok()?;
    if let Some(b) = s.total_byte_size.get_value() {
        return Some(*b as u64);
    }
    let width: usize = plan.schema().fields().iter().map(|f| f.data_type().primitive_width().unwrap_or(24)).sum();
    s.num_rows.get_value().map(|rows| (rows * width) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A query asked again is the same query, its comments and spacing aside, but not another one.
    #[test]
    fn a_query_asked_again_is_known_by_its_words() {
        let q = key("SELECT a FROM t WHERE b = 1");
        assert_eq!(key("/* run 1 */ SELECT a\n  FROM t -- the first\nWHERE b = 1"), q);
        assert_eq!(key("SELECT a /* a note */ FROM t WHERE b = 1 /* the end"), q);
        assert_ne!(key("SELECT a FROM t WHERE b = 2"), q);
    }

    #[tokio::test]
    async fn two_lakes_keep_their_query_times_apart() -> anyhow::Result<()> {
        let dir_a = std::env::temp_dir().join(format!("pondra-two-guards-{}", uuid::Uuid::new_v4()));
        let dir_b = std::env::temp_dir().join(format!("pondra-two-guards-{}", uuid::Uuid::new_v4()));
        let a = crate::store::Lake::open(dir_a.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let b = crate::store::Lake::open(dir_b.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        ran_here(&a, "select 1", 0, Duration::from_millis(50));
        let (seen_a, seen_b) = (a.state::<Seen>()?, b.state::<Seen>()?);
        assert!(best(&seen_a.took, "select 1").is_some(), "lake a forgot its query's time");
        assert!(best(&seen_b.took, "select 1").is_none(), "lake b knows a query it never ran");
        a.cat.close().await?;
        b.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
        Ok(())
    }

    /// Each reason says its words, and the ones the spread's code says are the code's own.
    #[test]
    fn each_reason_says_its_words() {
        assert_eq!(Why::Forced.to_string(), "?spread=1");
        assert_eq!(Why::WouldntPay.to_string(), "it wouldn't pay");
        assert_eq!(Why::NoSplit.to_string(), "no split of its plan is correct, or pays");
        assert_eq!(Why::FasterHere.to_string(), "it ran both ways, and runs faster here");
        assert_eq!(Why::OtherRelease.to_string(), "every other member runs another release");
        assert_eq!(Why::NoOtherOffers.to_string(), "no other live member offers what it needs");
        assert_eq!(Why::TooSmall { table: "orders".into(), files: 4, bytes: 5 << 20 }.to_string(), "orders is too small (4 files, 5242880 bytes)");
        assert_eq!(Why::Failed("x".into()).to_string(), "its spread failed: x");
        assert_eq!(Why::TempCall("f".into()).to_string(), "it calls f, a temporary function of this session");
    }

    /// A query that has not run here has no time, and no read rate: it is not learned, and it stays here.
    #[tokio::test]
    async fn a_query_not_run_here_is_not_learned_yet() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-e1-guard-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let link = Link { rtt: 0.001, rate: 1e9 };
        let w = weigh(&lake, "select 2", link, 0, 0, 0, 3);
        assert_eq!(w.here, None);
        assert!(!w.pays);
        assert!(!pays(&lake, "select 2", link, 0, 0, 0, 3));
        let rows = Choice::here(Why::NotLearned).rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "where");
        assert!(rows[0].1.starts_with("here: not learned yet"), "{}", rows[0].1);
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A time run here is learned; the read rate of one run guesses a query not run yet.
    #[tokio::test]
    async fn a_time_run_here_is_learned_and_a_read_rate_is_a_guess() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-e1-guard-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let link = Link { rtt: 0.001, rate: 1e9 };
        ran_here(&lake, "select 1", 0, Duration::from_millis(50));
        let w = weigh(&lake, "select 1", link, 0, 0, 0, 3);
        assert!(w.learned);
        assert_eq!(w.here, Some(0.05));
        ran_here(&lake, "select 5 from big", 64 << 20, Duration::from_secs(1));
        let w = weigh(&lake, "select 6 from other", link, 0, 0, 128 << 20, 3);
        assert!(!w.learned);
        assert!((w.here.unwrap() - 2.0).abs() < 1e-6, "{:?}", w.here);
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A query that ran both ways is decided by its times, not by the model.
    #[tokio::test]
    async fn a_query_run_both_ways_is_decided_by_its_times() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-e1-guard-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let link = Link { rtt: 0.001, rate: 1e9 };
        ran_here(&lake, "select 4", 0, Duration::from_millis(50));
        ran_spread(&lake, "select 4", Duration::from_millis(100));
        ran_spread(&lake, "select 4", Duration::from_millis(100));
        let w = weigh(&lake, "select 4", link, 0, 0, 0, 3);
        assert!(w.both.is_some());
        assert!(!w.pays);
        assert_eq!(w.cost, 0.0);
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// EXPLAIN reads only the links measured in the last ten minutes: it never probes one.
    #[tokio::test(start_paused = true)]
    async fn explain_reads_only_links_measured_in_the_last_ten_minutes() {
        let seen = Seen::default();
        assert!(cached(&seen, "b").is_none());
        seen.links.lock().unwrap().insert("b".to_string(), (Link { rtt: 0.01, rate: 1e8 }, Instant::now()));
        assert!(cached(&seen, "b").is_some());
        tokio::time::advance(Duration::from_secs(601)).await;
        assert!(cached(&seen, "b").is_none());
    }

    /// A spread choice's rows: `where`, `guard`, then a stage per stage; a choice that stays here has `where` alone.
    #[test]
    fn a_choice_says_where_its_numbers_and_its_stages() {
        let stage = Stage { runs: "each of 3 members".into(), does: "AggregateExec".into(), to: "the coordinator (here)".into() };
        let weighed = Weighed { moved: 0, steps: 0, read: 0, nodes: 3, link: Link { rtt: 0.0008, rate: 4.12e8 }, given: false, here: Some(0.91), learned: true, both: None, cost: 0.002, saved: 0.607, pays: true };
        let c = Choice { place: Place::Spread(3), why: Why::Pays, weighed: Some(weighed), stages: vec![stage.clone(), stage.clone()] };
        let types: Vec<String> = c.rows().into_iter().map(|r| r.0).collect();
        assert_eq!(types, ["where", "guard", "stage 1", "stage 2"]);
        let here = Choice { place: Place::Here, why: Why::OneNode, weighed: None, stages: vec![stage] };
        assert_eq!(here.rows().len(), 1);
    }
}
