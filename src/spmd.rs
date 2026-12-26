//! Distributed queries, SPMD style. Every live node runs the same SQL over its own slice of the
//! data, reading its files straight from the bucket, and the node that received the query (the
//! coordinator) finishes the plan over everyone's results. No coordinator service and no
//! scheduler: every node plans the same query the same way, so the plans' exchanges line up.
//! Two ways, chosen from DataFusion's own parallel plan:
//!
//! - **Gather.** The query's biggest append table is sliced; every other table is read whole by
//!   each node (broadcast, so star joins work). Each node runs the plan up to its first exchange —
//!   for an aggregation, the partial aggregate — and the coordinator merges.
//! - **Shuffle.** When the plan exchanges rows — a GROUP BY with many groups, a join of two big
//!   tables — each exchange becomes a step between nodes: every node runs a stage over its inputs
//!   and splits its output by the exchange's hash, a bucket per node and partition; the next stage
//!   on node j reads bucket j from every node, in node order. A final aggregate over rows spread
//!   across the nodes (a scalar subquery's `avg`) sends every node all the partial aggregates
//!   instead, and a table read whole that has to meet a sliced one by key keeps each node's own
//!   keys of it. The last stage's results go to the coordinator.
//!
//! Which queries: any single query — joins of every kind, subqueries, CTEs, unions — over this
//! lake's tables; keyed tables and history views are read whole, at the coordinator's snapshot. Whether a plan may
//! be split is decided operator by operator (`spread`): only what stays correct run this way runs
//! this way, and anything else runs on one node.
use pondra_base::sorts::Sorts;
use crate::manifest::Manifest;
use crate::query::{session_parsed, table_ref, Pruned};
use crate::node_state::NodeState;
use crate::spill::{Fill, Spill};
use crate::store::*;
use crate::guard::{Look, Why};
use crate::needs::{lacking, lacking_on_every, Need};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, reset_plan_states};
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::physical_plan::{displayable, ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod pieces;

/// Tables smaller than this aren't worth spreading (`PONDRA_SPREAD_MB`, 256).
fn spread_bytes() -> u64 { mb("PONDRA_SPREAD_MB") }

/// In a shuffle, tables smaller than this are read whole by every node, so joins broadcast them
/// (`PONDRA_BROADCAST_MB`, 64; 0 slices every table). A side that comes out under it goes whole after all (`skew::adapt`).
fn broadcast_bytes() -> u64 { crate::skew::broadcast_bytes() }

fn mb(var: &str) -> u64 { crate::env::value::<u64>(var) << 20 }

/// The members a statement may spread over: the live ones that make this member's plans (`Members::alike`: they run its
/// release) and offer the facts it calls for (`needs`), and how many are live. A statement worth spreading that leaves some
/// out says so (`fewer`).
#[derive(Debug, PartialEq)]
pub struct Over {
    pub nodes: Vec<String>,
    pub live: usize,
    /// The members that make its plans but lack a need it calls (`Over::of`), left out for it, and that need (`fewer`).
    pub for_needs: usize,
    pub need: Option<Need>,
}

/// What a statement calls (`Mentioned::functions`), by the parse it made of its text: `tree`'s, or else its text's own
/// (`Mentioned::of_text`, kept in its context). None where its text doesn't parse. Its own text only: `offering` reads its
/// views' too, where a need may hide in one.
pub fn calls_made(sql: &str, tree: Option<&crate::context::Parsed>) -> Option<crate::mentioned::Mentioned> {
    match tree.map(|t| &**t) {
        Some(Ok(statements)) => crate::mentioned::Mentioned::of_statements(sql, statements.iter().cloned(), true),
        Some(Err(_)) => None,
        None => crate::mentioned::Mentioned::of_text(sql, true),
    }
}

/// The members of `nodes` that offer every fact the functions `sql` (or `tree`, its parse) calls need (`engine::needs`), in
/// their order, and those needs: this member by its own facts as it runs (`NodeState::reported`), every other by what its
/// leader keeps of it (`Members::offers`). All of `nodes`, and no needs, where it calls no such function (its calls parsed only
/// where the lake has one and asks for it by name). A statement spreads over these (`Over::of`); a view's run is handed
/// whole (`views::placed`) or split by key (`rerun::split`) only to these. And the first need some member of `nodes` lacks
/// (None: each offers every one), which `Over::fewer` names.
pub async fn offering(members: &dyn crate::members::Members, lake: &Lake, sql: &str, tree: Option<&crate::context::Parsed>, mut nodes: Vec<String>) -> Result<(Vec<String>, Vec<(String, Need)>, Option<Need>)> {
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    let (calls, asked) = (std::sync::OnceLock::new(), AtomicBool::new(false));
    let named = |f: &str| {
        asked.store(true, Relaxed); // (the lake has a function a need goes with: `needs` asks only then)
        calls.get_or_init(|| calls_made(sql, tree)).as_ref().is_some_and(|m: &crate::mentioned::Mentioned| m.functions.contains(&f.to_lowercase()))
    };
    let mut needs = crate::engine::needs(lake, &named).await?;
    if asked.load(Relaxed) {
        // (and the calls of each view it reads, or one in that, as its plan makes them: a need may be in one, 12-14 audit L1)
        let mut all = std::collections::BTreeSet::new();
        for (_, view) in views_read(lake, sql).await? {
            all.extend(crate::mentioned::Mentioned::of_text(&view, true).into_iter().flat_map(|m| m.functions));
        }
        if !all.is_empty() {
            all.extend(calls.get().into_iter().flatten().flat_map(|m| m.functions.iter().cloned())); // (its own, read above)
            needs = crate::engine::needs(lake, &|f: &str| all.contains(&f.to_lowercase())).await?;
        }
    }
    let mut lacked = None;
    if !needs.is_empty() {
        let (offers, me, mine) = (members.offers(), members.me(), lake.node.reported());
        let offered = |n: &String, want: &Need| match n == me {
            true => mine.contains(want),
            false => offers.get(n).is_some_and(|o| o.contains(want)),
        };
        lacked = needs.iter().map(|(_, w)| *w).find(|w| nodes.iter().any(|n| !offered(n, w)));
        nodes.retain(|n| needs.iter().all(|(_, want)| offered(n, want)));
    }
    Ok((nodes, needs, lacked))
}

impl Over {
    /// The members a statement over `lake`'s members spreads over (`sql`, or `tree`, its parse). Of two or more live members, a
    /// statement that calls a function which needs a fact (`engine::needs`) spreads only over the members that offer it: where
    /// this member lacks it, or no live member offers it, it is refused by name before any work starts, and nothing runs.
    pub async fn of(members: &dyn crate::members::Members, lake: &Lake, sql: &str, tree: Option<&crate::context::Parsed>) -> Result<Over> {
        let live = members.nodes(); // (one look: the members alike are some of these)
        let count = live.len();
        let alike = members.alike(live);
        if count < 2 {
            return Ok(Over { live: count, nodes: alike, for_needs: 0, need: None });
        }
        let all = alike.len();
        let (nodes, needs, need) = offering(members, lake, sql, tree, alike).await?;
        if !needs.is_empty() {
            // (where this member lacks a need its statement calls, refused by name before any work starts)
            let mine = lake.node.reported();
            if let Some((what, want)) = needs.iter().find(|(_, w)| !mine.contains(w)) {
                let (offers, me) = (members.offers(), members.me());
                let elsewhere = offers.iter().any(|(a, o)| a != me && o.contains(want));
                return Err(if elsewhere { lacking(what, *want) } else { lacking_on_every(what, *want) });
            }
        }
        Ok(Over { live: count, for_needs: all - nodes.len(), nodes, need })
    }

    /// Here alone: a statement that isn't spread.
    pub fn here() -> Over { Over { nodes: vec![], live: 0, for_needs: 0, need: None } }

    /// Does it leave out a live member, for its release (another one, or none on record) or for a need it calls? Counted then
    /// (`pondra_spread_fewer_total{reason="release"}` or `"needs"`), and said in the statement's trace: a rolling upgrade's big
    /// queries run on the members that make the same plans, not quietly on one node.
    fn fewer(&self, lake: &Lake) -> bool {
        let release = self.live.saturating_sub(self.nodes.len() + self.for_needs);
        if release > 0 {
            crate::metrics::add(&lake.node.metrics.fewer_release, 1);
            crate::history::span(format!("{release} of {} live members left out: they run another or an unknown release", self.live), "", crate::clock::Instant::now());
        }
        if self.for_needs > 0 {
            crate::metrics::add(&lake.node.metrics.fewer_needs, 1);
            crate::history::span(format!("{} of {} live members left out: they lack {}", self.for_needs, self.live, self.need.map_or("what it needs", Need::word)), "", crate::clock::Instant::now());
        }
        release + self.for_needs > 0
    }

    /// Why a statement that leaves members out runs here (`check`, `writers`, `shuffled_insert`): for a need, where no release
    /// left one out too, `NoOtherOffers`; else `OtherRelease`.
    pub fn why_fewer(&self) -> Why {
        match self.for_needs > 0 && self.live == self.nodes.len() + self.for_needs {
            true => Why::NoOtherOffers,
            false => Why::OtherRelease,
        }
    }
}

/// What a query spread over `Over`'s members needs, found before it runs (`ready`): its tables sliced (`Main`), the link
/// it is weighed by with what it reads (`guard`), and whether it is to spread anyway (`forced`).
pub struct Ready { main: Main, guard: Option<(crate::guard::Link, u64)>, forced: bool }

/// Where a query runs (`App::choose`): here, for why; or over `Over`'s members, once `ready` has found what it needs; or
/// refused by name, before any work (`Over::of`: a function it calls needs a fact no member here has). A refusal is not a
/// run here: it is the statement's error.
pub enum Chosen { Here(Why), May(Over, Ready), Refused(anyhow::Error) }

/// One table's share on one node: manifests and files, and maybe the log tail (after..=upto).
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Part {
    pub table: String,
    pub manifests: Vec<Manifest>,
    pub files: Vec<DataFile>,
    pub tail: Option<(u64, u64)>,
    /// Sliced by a key's range (`ranges.rs`): only the rows in it, whatever the files hold.
    #[serde(default)]
    pub range: Option<crate::ranges::Range>,
    /// How far the files it names are purged of changed rows (`TableMeta::purged`), as the
    /// coordinator saw them: a node whose own entry is newer would skip old rows they still hold.
    #[serde(default)]
    pub purged: u64,
    /// Its share of an outside table's big files by byte ranges (step 11.9: `table_formats::Split`), each a range of one
    /// of `files`, which it reads by these ranges only. Empty: `files` whole.
    #[serde(default)]
    pub splits: Vec<crate::table_formats::Split>,
    /// The metadata file an own table's parts were dealt from (`pointer`): each member resolves that one, whatever its own
    /// entry says by then (`whole_of`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer: Option<String>,
}

/// The metadata an own table's parts are dealt from (`Part::pointer`): the first of its entry's `urls` (`ext`, as an entry
/// that another format keeps names it). None for a table of files (`ext_names`) and a Pondra table, which have none.
fn pointer(table: &str, meta: &TableMeta) -> Option<String> {
    if crate::ext_names::is(table) {
        return None;
    }
    meta.ext.as_ref().and_then(|s| s.urls.first().cloned())
}

/// One node's share of a query: gathering, the main table's part; shuffling, every table's.
/// `id` names the folder this node spills its results into, and is what frees them afterwards.
#[derive(Serialize, Deserialize, Clone)]
pub struct Slice {
    pub sql: String,
    pub parts: Vec<Part>,
    pub shuffle: Option<Shuffle>,
    #[serde(default)]
    pub id: String,
    /// The tables it reads whole, as the coordinator saw them, and how far into the log: every
    /// node reads the very same rows of them, whatever commit its own catalog is at.
    #[serde(default)]
    pub whole: Vec<(String, TableMeta)>,
    #[serde(default)]
    pub upto: u64,
    /// The lake's append tables it reads, whole or sliced, as the coordinator found them once `upto` was fixed (`Stood`). A table
    /// not among them (a coordinator from before slices said so) is asked of the member's own catalog, as every read is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stood: Vec<Stood>,
    /// The coordinator's partitions per query: every node plans with as many, whatever its cores,
    /// or their plans' exchanges wouldn't line up.
    #[serde(default)]
    pub partitions: usize,
    /// The tables of files outside the lake it reads (`ext.rs`), as the coordinator listed them.
    #[serde(default)]
    pub ext: Vec<(String, TableMeta)>,
    /// The facts its coordinator planned with (`learned.rs`): every node plans with these alone.
    #[serde(default)]
    pub learned: crate::learned::Given,
    /// EXPLAIN ANALYZE of the query (step 11.2): its reply carries what its part ran, with each operator's metrics
    /// (`shown`), as its fourth line.
    #[serde(default)]
    pub analyze: bool,
    /// The time zone of the session it was sent from, where it isn't the node's own (`set::zone`): every node plans its part
    /// in it (`shared`). A member from before slices carried one would plan in UTC, so a lake not yet at `format::ZONES`
    /// keeps such a session's queries on one node (`keeps_session`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    /// When the statement began, by its coordinator's clock (µs since 1970; 0: not said): `now()` in every member's part
    /// (`engine::Began`).
    #[serde(default)]
    pub began: i64,
    /// The node's own work (a view kept current): what its scans hold in memory is within that work's share (`hot::Seen`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub own: bool,
    /// The statement's parse, for the parts its coordinator plans itself (`shared`). Never sent: a member parses the
    /// text it is sent. None for a slice of another text (an INSERT's, a COPY's, an EXPLAIN ANALYZE's query).
    #[serde(skip)]
    pub tree: Option<crate::context::Parsed>,
}

/// Which table a name was as its statement was spread, and its `$deleted` then (`query::stands`): by the time a member reads its part, the
/// name may be another table's (a view replaced), whose `$deleted` holds none of the old rows of the files dealt.
#[derive(Serialize, Deserialize, Clone)]
pub struct Stood {
    table: String,
    of: crate::store::Itself,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deleted: Option<TableMeta>,
}

/// Each of `tables` that is an append table of the lake, as it stands now that how far the log goes is fixed (`Slice::stood`).
async fn stood(lake: &Lake, tables: impl Iterator<Item = (&String, &TableMeta)>) -> Result<Vec<Stood>> {
    let mut out = vec![];
    for (t, meta) in tables.filter(|(_, m)| m.key.is_empty() && m.ext.is_none()) {
        out.push(Stood { table: t.clone(), of: meta.itself(t), deleted: crate::query::stands(lake, t, meta).await?.map(Arc::unwrap_or_clone) });
    }
    Ok(out)
}

/// A statement's start, for its slices (`Slice::began`).
fn now_us() -> i64 { crate::clock::wall_us() as i64 }

impl Slice {
    /// `sql` as every way of spreading one begins its members' slices (`shares`, `writers`, `spread_once`), no part of its
    /// `tables` dealt yet: under an id of its own (the folder every node spills its results into), with what every node
    /// must plan alike: this one's partitions, the facts it plans with (`learned.rs`), the statement's start and the session's time zone.
    fn of(lake: &Lake, sql: &str, tables: &[String], ext: &[(String, TableMeta)], upto: u64) -> Slice {
        Slice { sql: sql.into(), parts: vec![], shuffle: None, id: uuid::Uuid::new_v4().to_string(), whole: vec![], upto, stood: vec![], partitions: lake.partitions(), ext: ext.to_vec(), learned: crate::learned::of(tables), analyze: false, began: now_us(), own: false, zone: crate::set::zone(), tree: None }
    }

    /// What its coordinator said of `table` (`stood`): its `$deleted`, or that it had none.
    fn known(&self, table: &str) -> Option<Option<Arc<TableMeta>>> { self.stood.iter().find(|s| s.table == table).map(|s| s.deleted.clone().map(Arc::new)) }

    fn job(&self) -> String {
        self.shuffle.as_ref().map_or_else(|| self.id.clone(), |sh| sh.id.clone())
    }
}

/// Who plays each member's part of a shuffle now (step 11.5): the member itself, or once it is gone a live one, its stand-in (`stand_in`),
/// and which of a lost member's steps every live member plays a share of (step 11a: `shared`).
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Hosts {
    /// By member; empty: the members themselves. Only members of one release share a query, so what goes on the wire may change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    of: Vec<String>,
    /// The lost members' steps played in shares (`Shared`); empty while no member is gone, or none of its steps is shared.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    shared: Vec<Shared>,
}

/// Member `member`'s steps `steps` played in shares (step 11a), share `j` by `hosts[j]`: each live member plays one, over its own
/// cut of the member's parts (`dealt_again`). The cut is the coordinator's alone; a share is sent its own, in its slice.
#[derive(Serialize, Deserialize, Clone)]
pub struct Shared {
    pub member: usize,
    pub steps: Vec<usize>,
    pub hosts: Vec<String>,
    #[serde(skip)]
    pub parts: Arc<Vec<Vec<Part>>>,
}

impl Hosts {
    /// The node that plays member `i`'s part now.
    fn on<'a>(&'a self, nodes: &'a [String], i: usize) -> &'a String { self.of.get(i).unwrap_or(&nodes[i]) }

    /// Whether member `i`'s part is played by a stand-in, not by the member itself.
    fn moved(&self, nodes: &[String], i: usize) -> bool { self.on(nodes, i) != &nodes[i] }

    /// The members on their own part and not in `gone`, in member order: those that may play a stand-in or a share.
    pub fn live<'a>(&'a self, nodes: &'a [String], gone: &'a [usize]) -> impl Iterator<Item = usize> + 'a {
        (0..nodes.len()).filter(move |&i| !self.moved(nodes, i) && !gone.contains(&i))
    }

    /// Member `d` is gone: the next live member after it, round robin, of those still on their own part and not gone with it
    /// (`gone`), plays its part. (When places come, of `d`'s place, read from its member record: seam 1.)
    fn stand_in(&mut self, nodes: &[String], gone: &[usize], d: usize) {
        let live: Vec<usize> = self.live(nodes, gone).collect();
        let i = (d + 1..nodes.len()).chain(0..d).find(|i| live.contains(i)).expect("a live member");
        if self.of.is_empty() {
            self.of = nodes.to_vec(); // (filled the first time a member is stood in for: an undisturbed shuffle sends nothing more)
        }
        self.of[d] = nodes[i].clone();
    }

    /// Member `i`'s step `step` where it is played in shares, if it is (`Shared`).
    pub fn share_of(&self, i: usize, step: usize) -> Option<&Shared> {
        self.shared.iter().find(|s| s.member == i && s.steps.contains(&step))
    }

    /// Whether node `host` plays a share of some member's step: a member gone that does takes its shares with it (`lost`).
    fn holds_share(&self, host: &str) -> bool { self.shared.iter().any(|s| s.hosts.iter().any(|h| h == host)) }
}

/// A shuffle, as one node takes part in it.
#[derive(Serialize, Deserialize, Clone)]
pub struct Shuffle {
    pub id: String,
    pub nodes: Vec<String>,
    pub me: usize,
    pub step: usize, // a hash exchange (bottom-up); the number of them: the last stage
    pub how: How,
    /// This step's partitions too big for one node, shared out (`skew.rs`).
    #[serde(default)]
    pub splits: Vec<crate::skew::Split>,
    /// This step's joins gone broadcast after all, one side come out small (`skew::adapt`, step 11.7).
    #[serde(default)]
    pub broadcasts: Vec<crate::skew::Broadcast>,
    /// The merged build keys of the joins whose probe side this step runs, by its exchange, for its scans' filter
    /// (`join_filters`, step 11.8).
    #[serde(default)]
    pub filters: Vec<(usize, crate::join_filters::Sent)>,
    /// A second try of this step: the coordinator ran it again after a failure (`run`).
    #[serde(default)]
    pub again: bool,
    /// Its pieces wait in the lake's store, not with the members that made them (`pieces::InStore`): as its
    /// coordinator's node was given (`NodeState::pieces_in_store`), for every member of the job alike.
    #[serde(default)]
    pub in_store: bool,
    /// Its steps run at once on every member, each step's takes waiting for the pieces of the step below (redesign step
    /// 11, piece 11.4b), not one step after another as its coordinator steps them, but where a join may share out a hot
    /// partition (11.4c: `at_once`): as its coordinator chose for the job (`spread_once`). A take of a step not yet put
    /// waits for it (`pieces::kept_when`).
    #[serde(default)]
    pub streamed: bool,
    /// Who plays each member's part (step 11.5: `Hosts`), where a member gone is played by a live one, a stand-in (`run`).
    #[serde(default)]
    pub hosts: Hosts,
    /// Which share of member `me`'s part this step plays (`Shared`). None: all of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share: Option<usize>,
    /// Its last step writes its rows into a table's folder, not to its coordinator: an `INSERT … SELECT` whose plan takes
    /// exchanges (`insert`, B1c). None: a query's.
    #[serde(default)]
    pub write: Option<Write>,
    /// The job whose key ranges route its hash exchanges (step 11, J8): a row goes to the member that owns its key
    /// (`place::Ranges` of the job over `nodes`), the same member every run while the members stay, and one share of the
    /// keys moves when one joins or leaves. None: by the hash's modulo, a query's.
    #[serde(default)]
    pub placed: Option<String>,
}

/// A shuffled `INSERT`'s last step, as one member's part writes it (`Shuffle::write`): the table, and the row ids its rows
/// take, a block of the commit's reserved for this part (`shuffled_insert`).
#[derive(Serialize, Deserialize, Clone)]
pub struct Write {
    pub table: String,
    pub stamp: Option<crate::log::Reserved>,
}

/// What a shuffle's coordinator ends with (`run`): the answer's rows, or for a write (`Shuffle::write`), the columns and
/// files every member wrote, for one commit.
enum Out {
    Rows(Vec<RecordBatch>),
    Written(crate::write::Written),
}

/// One place a member's pieces of an exchange lie: the node, and its job's key there.
pub(crate) struct Source {
    pub(crate) member: usize,
    pub(crate) host: String,
    pub(crate) key: String,
}

impl Shuffle {
    /// Its job's key on this node: the shuffle's id, or for a stand-in, the id and the part it plays (and for a share, which).
    pub(crate) fn key(&self) -> String {
        match self.stands_in() {
            true => played(&self.id, self.me, self.share),
            false => self.id.clone(),
        }
    }

    /// Whether this step plays member `me`'s part for a member gone (a stand-in's: `run`), on a node that has its own part too:
    /// its job here is kept apart from that node's own (`key`).
    pub(crate) fn stands_in(&self) -> bool { self.hosts.moved(&self.nodes, self.me) }

    /// What a try's pieces are named after, so no try writes over another's still on this node: "" for the first, `r`
    /// for a second (`again`), and after a member gone, the number of parts moved to stand-ins (`hosts`).
    pub(crate) fn tried(&self) -> String {
        let moved = (0..self.nodes.len()).filter(|&i| self.hosts.moved(&self.nodes, i)).count();
        format!("{}{}", if self.again { "r" } else { "" }, if moved > 0 { moved.to_string() } else { String::new() })
    }

    /// Where member `i`'s pieces of exchange `k` lie: with whoever plays its part, or where its part's step `k` is played in
    /// shares (`Hosts::share_of`): one source a share, in share order. A second and later source is another share of the same
    /// step, whose pieces are the member's together: `received` takes them from every source alike.
    pub(crate) fn sources(&self, i: usize, k: usize) -> Vec<Source> {
        if let Some(shared) = self.hosts.share_of(i, k) {
            return shared.hosts.iter().enumerate().map(|(j, host)| Source { member: i, host: host.clone(), key: played(&self.id, i, Some(j)) }).collect();
        }
        let (host, key) = match self.hosts.moved(&self.nodes, i) {
            true => (self.hosts.on(&self.nodes, i).clone(), played(&self.id, i, None)),
            false => (self.nodes[i].clone(), self.id.clone()),
        };
        vec![Source { member: i, host, key }]
    }
}

/// The key of a stand-in's job for member `i`'s part of shuffle `id` (`Shuffle::key`), or of its share `j` (`Shared`): `id~i`,
/// or `id~i.j`. `shuffle_of` cuts either at the `~`.
fn played(id: &str, i: usize, share: Option<usize>) -> String {
    match share {
        Some(j) => format!("{id}~{i}.{j}"),
        None => format!("{id}~{i}"),
    }
}

/// The shuffle a job's key is of (`Shuffle::key`): the key itself, or a stand-in's without its part.
fn shuffle_of(key: &str) -> &str { key.split_once('~').map_or(key, |(id, _)| id) }

/// `query` by a shuffle: its rows, or None where no split of its plan is correct, or pays.
#[allow(clippy::too_many_arguments)]
async fn shuffled(lake: &Lake, nodes: &[String], me: &str, sql: &str, tree: Option<&crate::context::Parsed>, analyze: bool, tables: &[String], main: &str, guard: Option<(crate::guard::Link, u64)>, scope: &crate::rights::Scope) -> Result<Option<Vec<RecordBatch>>> {
    match shuffle(lake, nodes, me, sql, tree, analyze, tables, main, guard, None, None, scope).await? {
        Some(Out::Rows(rows)) => Ok(Some(rows)),
        Some(Out::Written(..)) => bail!("a query's shuffle wrote files"),
        None => Ok(refused(Why::NoSplit)),
    }
}

/// The ways a shuffle is tried, cheapest first.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
pub enum How {
    Ranged,      // as Broadcast, the big tables sliced by one key's ranges (`ranges.rs`)
    Broadcast,   // small tables read whole by every node; joins as DataFusion plans them
    Partitioned, // …and every join shuffles both sides by its key (two big tables meet)
    Sliced,      // every append table sliced (a small table on the kept side of an outer join)
}

/// Run `sql` across `nodes` (this node is `me`), or None if it should just run here. `tree`: its parse, for the parts
/// planned here (`Slice::tree`). `analyze`: its EXPLAIN ANALYZE, answered as DataFusion's is, with what each member's
/// part of each step ran (`explained`, step 11.2).
#[allow(clippy::too_many_arguments)]
pub async fn query(lake: &Lake, over: &Over, me: &str, sql: &str, tree: Option<&crate::context::Parsed>, ready: Ready, analyze: bool, scope: &crate::rights::Scope) -> Result<Option<Vec<RecordBatch>>> {
    let Ready { main: m, guard, .. } = ready; // (what `ready` checked and found: its checks are made before this)
    let nodes = &over.nodes[..];
    // (a query that shuffled before shuffles again: the plan here that looks for a gather is made no more, 17 to 40 ms of
    // a TPC-DS shuffle's start on one local node, before its own plan; on GCP's 2 cores, its first step began 82 to 182 ms
    // after its statement, 12-06)
    if crate::guard::shuffles(lake, sql) {
        return shuffled(lake, nodes, me, sql, tree, analyze, &m.tables, &m.main, guard, scope).await;
    }
    let mine = nodes.iter().position(|n| n == me).context("not a member")?;
    let slices = shares(lake, nodes, sql, tree, analyze, &m, scope).await?;
    let (id, upto) = (slices[mine].id.clone(), slices[mine].upto);
    let (ctx, plan) = timed("a gather's plan", me, plan(lake, &slices[mine], scope)).await?;
    // Gather when everything below the plan's first gather splits over the nodes as it is (each
    // node's share of the main table, the others whole); shuffle when it takes exchanges.
    let Some(cut) = gather_cut(&plan) else {
        crate::guard::took_shuffle(lake, sql);
        return shuffled(lake, nodes, me, sql, tree, analyze, &m.tables, &m.main, guard, scope).await;
    };
    if let Some((link, read)) = guard {
        if !crate::guard::pays(lake, sql, link, gather_moved(&cut, read, nodes.len()), 0, read, nodes.len()) {
            return Ok(refused(Why::WouldntPay));
        }
    }
    // Gather: every node computes its partial result at the same time (this one: its files and,
    // as one more slice, the log tail).
    let tail = Slice { parts: vec![Part { pointer: pointer(&m.main, &m.meta), table: m.main.clone(), tail: Some((m.meta.tiered, upto)), purged: m.meta.purged(), ..Default::default() }], ..slices[mine].clone() };
    let _spilled = crate::spill::Gone(id.clone(), lake.node.clone()); // (what this node spills for it goes however it ends: failed, or its client gone)
    let runs = nodes.iter().zip(&slices).map(|(node, s)| async move {
        match node == me {
            true => Ok((String::new(), vec![])), // below
            false => timed("its share", node, remote(node, s, &lake.node)).await,
        }
    });
    let mine_now = cut.children()[0].clone();
    let ours = timed("its share", me, drain(&mine_now, stage_ctx(&ctx), &id, "here", &lake.node));
    let tail = async {
        let (after, upto) = tail.parts[0].tail.expect("tail");
        match upto > after { true => timed("the log tail", me, stage(lake, &tail, scope)).await, false => Ok((String::new(), vec![])) } // no log tail: nothing to do
    };
    let gathered = async {
        let (runs, ours, (tail_ran, tail)) = futures::future::try_join3(futures::future::try_join_all(runs), ours, tail).await?;
        // (EXPLAIN ANALYZE: what each member's share ran, this node's as it ran here, then the log tail's)
        let mut ran_by: Vec<(String, String)> = vec![];
        for (i, (reply, _)) in runs.iter().enumerate().filter(|_| analyze) {
            ran_by.extend(if i == mine { Some(shown(&mine_now)) } else { ran(reply) }.map(|plan| (format!("member {i}"), plan)));
        }
        ran_by.extend(ran(&tail_ran).filter(|_| analyze).map(|plan| (format!("member {mine}, the log tail"), plan)));
        let mut parts: Vec<Vec<Spill>> = runs.into_iter().map(|(_, parts)| parts).collect();
        parts.extend([ours, tail]);
        let (rows, finish) = timed("the finish", me, finished(&ctx, &plan, Some(&cut), parts.into_iter().flatten().collect())).await?;
        if analyze { explained(&finish, ran_by) } else { Ok(rows) }
    };
    gathered.await.map(Some)
}

/// What `query` and `would` deal a query to the members in: each member's slice of its biggest append table, the others whole
/// (`Main`), with one id and the log's upto as the coordinator sees them.
async fn shares(lake: &Lake, nodes: &[String], sql: &str, tree: Option<&crate::context::Parsed>, analyze: bool, m: &Main, scope: &crate::rights::Scope) -> Result<Vec<Slice>> {
    let parts = deal(lake, &m.meta, &m.main, nodes.len()).await?;
    let whole = whole(lake, &m.tables, &[&m.main], scope).await?; // (before how far the log goes is read)
    let slice = Slice { whole, analyze, own: scope.nodes_own(), tree: tree.cloned(), ..Slice::of(lake, sql, &m.tables, &m.ext, lake.visible()) };
    let slice = Slice { stood: stood(lake, [(&m.main, &m.meta)].into_iter().chain(slice.whole.iter().map(|(t, w)| (t, w)))).await?, ..slice };
    Ok(parts.into_iter().map(|p| Slice { parts: vec![p], ..slice.clone() }).collect())
}

/// The exchange a plan gathers at, if everything below it splits over the nodes as it is (the cut `query` gathers at).
fn gather_cut(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    find_cut(plan).filter(|c| {
        let mut exchanges = vec![]; // (a gather has none: they take a shuffle)
        !hashed(c) && spread(&c.children()[0], &mut exchanges) == Some(Spread::Split) && exchanges.is_empty()
    })
}

/// The bytes a gather's members send to the coordinator, weighed as `query` weighs them: what the cut's input is estimated
/// to be (or three times what the tables read, if DataFusion doesn't know), less this member's own share of it.
fn gather_moved(cut: &Arc<dyn ExecutionPlan>, read: u64, n: usize) -> u64 {
    crate::guard::bytes_out(&cut.children()[0]).unwrap_or(3 * read) * (n as u64 - 1) / n as u64
}

/// A plan's operator as one line, cut at 160 characters, for EXPLAIN's stages.
fn one_line(p: &Arc<dyn ExecutionPlan>) -> String {
    let line = displayable(p.as_ref()).one_line().to_string();
    let line = line.trim();
    match line.char_indices().nth(160) {
        Some((at, _)) => format!("{}…", &line[..at]),
        None => line.to_string(),
    }
}

/// What a gather's two stages say for EXPLAIN (`Choice::rows`): each member's share, then the coordinator's finish.
fn gather_stages(cut: &Arc<dyn ExecutionPlan>, n: usize, main: &str) -> Vec<crate::guard::Stage> {
    vec![
        crate::guard::Stage { runs: format!("each of {n} members, on its share of {main} (this one with the log tail)"), does: one_line(&cut.children()[0]), to: "the coordinator (here)".into() },
        crate::guard::Stage { runs: "here, the coordinator".into(), does: format!("{}, then the plan above it", one_line(cut)), to: "the answer".into() },
    ]
}

/// What a query needs to spread over `over`'s members, found before it runs (`Look::Run`) or only said (`Look::Explain`, for
/// EXPLAIN): the checks `query` made, in their order. Why it stays here is `Err`, printed as it is decided on `Look::Run`
/// (`refused`; not `OneNode`, which was never printed).
#[allow(clippy::too_many_arguments)]
pub async fn ready(lake: &Lake, over: &Over, me: &str, sql: &str, tree: Option<&crate::context::Parsed>, force: bool, look: Look, scope: &crate::rights::Scope) -> Result<Result<Ready, Why>> {
    let out = check(lake, over, me, sql, tree, force, look, scope).await?;
    if let (Err(why), Look::Run) = (&out, look) {
        if *why != Why::OneNode {
            refused::<()>(why);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn check(lake: &Lake, over: &Over, me: &str, sql: &str, tree: Option<&crate::context::Parsed>, force: bool, look: Look, scope: &crate::rights::Scope) -> Result<Result<Ready, Why>> {
    if over.live < 2 {
        return Ok(Err(Why::OneNode));
    }
    if stays_here(lake, sql, force) {
        return Ok(Err(Why::FasterHere));
    }
    let m = match sliced(lake, over.live, sql, tree, force, scope).await? {
        Ok(m) => m,
        Err(why) => return Ok(Err(why)),
    };
    let nodes = &over.nodes[..];
    let left_out = match look {
        Look::Run => over.fewer(lake) && nodes.len() < 2, // (counted and traced whatever is left)
        Look::Explain => over.live > nodes.len() && nodes.len() < 2,
    };
    if left_out {
        return Ok(Err(over.why_fewer()));
    }
    // Whether it pays (`guard.rs`), unless it is to spread anyway: the slowest link, what it reads. Said, not measured,
    // for EXPLAIN: a link not measured recently is no link.
    let guard = match force {
        true => None,
        false => match look {
            Look::Run => match crate::guard::slowest(lake, nodes, me).await {
                Some(link) => Some((link, reads(lake, &m.tables, scope).await?)),
                None => return Ok(Err(Why::LinkUnmeasured)),
            },
            Look::Explain => match crate::guard::known_slowest(lake, nodes, me) {
                Some(link) => Some((link, reads(lake, &m.tables, scope).await?)),
                None => None,
            },
        },
    };
    Ok(Ok(Ready { main: m, guard, forced: force }))
}

/// Where a query that `ready` found could spread would run, said for EXPLAIN (`App::choice`) without running anything: no
/// member is asked, no job opened, nothing counted or learned. A gather's two stages and its numbers are said; a shuffle's
/// are not (its run plans it each way).
pub async fn would(lake: &Lake, over: &Over, ready: Ready, me: &str, sql: &str, scope: &crate::rights::Scope) -> Result<crate::guard::Choice> {
    use crate::guard::{Choice, Place};
    let (nodes, n) = (&over.nodes[..], over.nodes.len());
    let Ready { main: m, guard, forced } = ready;
    let cut = match crate::guard::shuffles(lake, sql) {
        true => None,
        false => {
            let mine = nodes.iter().position(|x| x == me).context("not a member")?;
            let slices = shares(lake, nodes, sql, None, false, &m, scope).await?;
            let (_, plan) = plan(lake, &slices[mine], scope).await?;
            gather_cut(&plan)
        }
    };
    let Some(cut) = cut else {
        let (place, why) = match (forced, crate::guard::settled(lake, sql), guard.is_some()) {
            (true, _, _) => (Place::Spread(n), Why::Forced),
            (false, Some(true), _) => (Place::Spread(n), Why::FasterSpread),
            (false, _, false) => (Place::Maybe(n), Why::NotMeasuredYet),
            (false, _, true) => (Place::Maybe(n), Why::Shuffle),
        };
        return Ok(Choice { place, why, weighed: None, stages: vec![] });
    };
    let stages = gather_stages(&cut, n, &m.main);
    if forced {
        return Ok(Choice { place: Place::Spread(n), why: Why::Forced, weighed: None, stages });
    }
    let Some((link, read)) = guard else {
        return Ok(Choice { place: Place::Maybe(n), why: Why::NotMeasuredYet, weighed: None, stages });
    };
    let w = crate::guard::weigh(lake, sql, link, gather_moved(&cut, read, n), 0, read, n);
    let (place, why) = match (w.pays, w.both.is_some(), w.here.is_some()) {
        (true, true, _) => (Place::Spread(n), Why::FasterSpread),
        (true, false, _) => (Place::Spread(n), Why::Pays),
        (false, _, false) => (Place::Here, Why::NotLearned),
        (false, _, true) => (Place::Here, Why::WouldntPay),
    };
    Ok(Choice { place, why, weighed: Some(w), stages })
}

/// What a query spread over the nodes reads: its tables, those of files outside the lake, and the
/// one sliced — the biggest append table. Keyed tables (and history views) are read whole: a key's versions are spread
/// over the files, so a share of the files isn't a share of the rows. None: it runs on one node.
struct Main {
    tables: Vec<String>,
    ext: Vec<(String, TableMeta)>,
    main: String,
    meta: TableMeta,
}

/// Whether a table's files may be dealt out: not a keyed table's (a key's versions are spread over
/// them) nor a history view's (each version's `__end_at` is the next version's, in any file).
fn sliceable(m: &TableMeta) -> bool { m.key.is_empty() && m.history.is_none() }

async fn sliced(lake: &Lake, nodes: usize, sql: &str, tree: Option<&crate::context::Parsed>, force: bool, scope: &crate::rights::Scope) -> Result<Result<Main, Why>> {
    let Some(tables) = read(lake, sql, tree).await? else { return Ok(Err(Why::NotOneQuery)) };
    if tables.iter().any(|t| crate::ext::local(lake, t)) {
        return Ok(Err(Why::LocalFiles));
    }
    let ext = crate::ext::of(lake, &tables, scope).await?; // (tables of files outside the lake, listed once: every node reads these)
    let mut main: Option<(String, TableMeta, u64)> = None;
    for t in &tables {
        let Some(meta) = crate::ext::meta(lake, t, scope).await?.filter(sliceable) else { continue };
        let bytes = size(&meta).1;
        if main.as_ref().is_none_or(|m| bytes > m.2) {
            main = Some((t.clone(), meta, bytes));
        }
    }
    let Some((main, meta, bytes)) = main else { return Ok(Err(Why::NoAppendTable)) };
    let files = size(&meta).0;
    if files == 0 || (!force && (files < nodes || bytes < spread_bytes())) {
        return Ok(Err(Why::TooSmall { table: main, files, bytes })); // (`force`: spread anyway, for tests)
    }
    Ok(Ok(Main { tables, ext, main, meta }))
}

/// The shares a statement's rows are written in by every node at once (`copy`, `insert`), when
/// they split over the nodes as they are — its biggest append table sliced, the others read whole,
/// nothing to combine or order: each node writes its own share, this one its share and the log
/// tail. Every node writing pays however slow the links are: only counts and files' entries cross
/// them. None: it is written from here.
async fn writers<'a>(lake: &Lake, over: &'a Over, me: &str, sql: &str, as_of: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<Vec<(&'a str, Slice)>>> {
    if over.live < 2 {
        return Ok(refused(Why::OneNode));
    }
    let Main { tables, ext, main, meta } = match sliced(lake, over.live, sql, None, forced(), scope).await? {
        Ok(m) => m,
        Err(why) => return Ok(refused(why)),
    };
    let nodes = &over.nodes[..];
    if over.fewer(lake) && nodes.len() < 2 {
        return Ok(refused(over.why_fewer()));
    }
    let mine = nodes.iter().position(|n| n == me).context("not a member")?;
    let whole = whole(lake, &tables, &[&main], scope).await?; // (before how far the log goes is read)
    let slice = Slice { whole, own: scope.nodes_own(), ..Slice::of(lake, sql, &tables, &ext, as_of.unwrap_or_else(|| lake.visible())) };
    let slice = Slice { stood: stood(lake, [(&main, &meta)].into_iter().chain(slice.whole.iter().map(|(t, w)| (t, w)))).await?, ..slice };
    let of = |p: Part| Slice { parts: vec![p], ..slice.clone() };
    let mut shares: Vec<(&str, Slice)> = nodes.iter().map(String::as_str).zip(deal(lake, &meta, &main, nodes.len()).await?.into_iter().map(of)).collect();
    let (_, plan) = plan(lake, &shares[mine].1, scope).await?;
    let mut exchanges = vec![];
    if plan.name().starts_with("Sort") || plan.name() == "LeanExec" || spread(&plan, &mut exchanges) != Some(Spread::Split) || !exchanges.is_empty() {
        return Ok(refused(Why::RowsDontSplit));
    }
    if meta.ext.is_none() && slice.upto > meta.tiered {
        shares.push((&nodes[mine], of(Part { pointer: pointer(&main, &meta), table: main, tail: Some((meta.tiered, slice.upto)), purged: meta.purged(), ..Default::default() })));
    }
    Ok(Some(shares))
}

/// A share sent to the node that writes it (`/cluster/{what}`), and its answer; given up once that node stops answering at
/// all (`while_answers`): a share sent to a member frozen fails its statement, not holds it for as long as it is frozen
/// (12-01 audit M4).
async fn ask<A: Serialize, R: serde::de::DeserializeOwned>(from: &NodeState, node: &str, what: &str, body: &A) -> Result<R> {
    while_answers(from, node, async {
        let res = crate::calls::call(from, node, crate::calls::Call::json(format!("/cluster/{what}"), body)?).await?;
        ensure!(res.ok(), "{node}: {}", res.text().await?);
        Ok(res.json::<R>().await?)
    })
    .await
}

/// `COPY … TO` a folder across the nodes (`copy.rs`): each writes its share's files. Every share
/// runs to its end, whatever happens to the others: a failed COPY's files are then all written,
/// and can be taken away. None: it is written from here.
pub async fn copy(lake: &Lake, over: &Over, me: &str, sql: &str, target: &crate::copy::Target, scope: &crate::rights::Scope) -> Result<Option<u64>> {
    if keeps_session(lake).await {
        return Ok(refused(Why::Settings)); // (a query's and an INSERT's are asked before: `App::here_only_why`)
    }
    let Some(shares) = writers(lake, over, me, sql, None, scope).await? else { return Ok(None) };
    let runs = shares.iter().map(|(node, s)| async move {
        match *node == me {
            true => copy_share(lake, s, target, scope).await,
            false => ask(&lake.node, node, "copy", &(s, target)).await,
        }
    });
    let wrote = futures::future::join_all(runs).await;
    // (a member that can't be asked may be writing its share still, and nobody can tell it to stop: written again from here,
    // its rows were there twice once its files came)
    let unheard = |out: &Result<u64>| out.as_ref().is_err_and(|e| unheard(&lake.node, e));
    for (node, _) in shares.iter().zip(&wrote).filter(|((node, _), out)| *node != me && unheard(out)).map(|(s, _)| s) {
        if may_run(&lake.node, node).await {
            return Err(crate::codes::coded("40003", format!("COPY … TO {}: {node} stopped answering while it wrote its share, which may still come: look at the folder once {node} is back or gone for good, then run it again (OVERWRITE replaces what is there)", target.to)));
        }
    }
    Ok(Some(wrote.into_iter().sum::<Result<u64>>()?))
}

/// Did what was asked of a member end with no word of it, so that it may have been done, or be running there still: the member
/// stopped answering (`while_answers`), or its answer was lost? Not when it refused, nor when it was never reached.
fn unheard(here: &NodeState, e: &anyhow::Error) -> bool { e.downcast_ref::<Quiet>().is_some() || !crate::calls::unsent(here, e) }

/// Whether what was asked of `host` may be running there still, though its answer won't come: not when it answers, as its
/// caller's connection has ended there, nor when its machine says nothing listens at its address.
async fn may_run(here: &NodeState, host: &str) -> bool {
    match tokio::time::timeout(Duration::from_secs(5), get(here, host, "/healthz".to_string())).await {
        Ok(Ok(_)) => false,
        Ok(Err(e)) => !e.chain().any(|e| e.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)),
        Err(_) => true,
    }
}

/// This node's share of a `COPY … TO`, written: how many rows.
pub async fn copy_share(lake: &Lake, s: &Slice, target: &crate::copy::Target, scope: &crate::rights::Scope) -> Result<u64> {
    crate::ext::register(lake, &target.to, scope).await?;
    crate::learned::given(lake, &s.learned, crate::ext::scope(true, async {
        crate::ext::prime(lake, &s.ext, scope).await?;
        let (ctx, df) = shared(lake, s, scope).await?;
        crate::ext_names::formats_into(lake, &ctx, &target.format).await?; // (an extension's file format: its part, step 15-6)
        crate::copy::write(datafusion::prelude::DataFrame::new(crate::engine::state_of(&ctx), df.into_parts().1), target).await
    }))
    .await
}

/// `INSERT … SELECT` (and so `CREATE TABLE … AS`) across the nodes (`write.rs`), as `copy`: each
/// writes its share's Parquet files into the table's folder, under the one commit `stamp` reserved
/// and a block of row ids of its own, and the leader records them all in one commit. None: it is
/// written from here.
///
/// A query whose rows don't split so (a GROUP BY, a join of two big tables) is shuffled instead, where it pays or the
/// statement asks to spread (`SPREAD`), and its members write its last step's rows (`shuffled_insert`, B1c).
///
/// `as_of`: the commit every node reads its tables as of (`Slice::upto`: their logs up to it, and the changes made up to
/// it, so a DELETE after it takes no row away), as a view's filling reads its source (`views::Fill::upto`). None: the
/// latest this node sees. Rows tiered into files after it are in them still: the query keeps them out itself (`WHERE
/// _version <= …`), as a filling's does.
#[allow(clippy::too_many_arguments)]
pub async fn insert(lake: &Lake, over: &Over, me: &str, sql: &str, table: &str, stamp: Option<(crate::log::Reserved, &crate::log::To)>, as_of: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<crate::write::Written>> {
    let Some(shares) = writers(lake, over, me, sql, as_of, scope).await? else { return shuffled_insert(lake, over, me, sql, table, stamp, as_of, scope).await };
    let mut stamps = vec![];
    for i in 0..shares.len() {
        stamps.push(match stamp {
            Some((r, to)) => Some(crate::log::Reserved { block: if i == 0 { r.block } else { to.block().await? }, ..r }),
            None => None,
        });
    }
    let runs = shares.iter().zip(stamps).map(|((node, s), stamp)| async move {
        match *node == me {
            true => insert_share(lake, s, table, stamp, scope).await,
            false => ask(&lake.node, node, "insert", &(s, table, stamp)).await,
        }
    });
    gathered(lake, table, futures::future::join_all(runs).await).map(Some)
}

/// The shares of a write of `table` gathered for its one commit: their columns (every share's the same), files, and what the
/// table's checks did with their rows (`write::Checked::joined`: every share's went through the same checks). One
/// failed, or they wrote different columns: nothing is committed, so the files the others wrote are deleted now, as a
/// failed write's own are (`tier::Putting`), not left for the sweep a day later (12-02 audit L1).
pub(crate) fn gathered(lake: &Lake, table: &str, shares: Vec<Result<crate::write::Written>>) -> Result<crate::write::Written> {
    let (wrote, failed): (Vec<_>, Vec<_>) = shares.into_iter().partition(Result::is_ok);
    let mut wrote: Vec<crate::write::Written> = wrote.into_iter().flatten().collect();
    let of: Vec<crate::store::Itself> = wrote.iter().filter_map(|w| w.of.clone()).collect(); // (a node from before 12-22 doesn't say)
    let refused = match failed.into_iter().find_map(Result::err) {
        Some(e) => Some(e),
        None if !wrote.windows(2).all(|w| w[0].columns == w[1].columns) => Some(anyhow::anyhow!("nodes wrote {table} with different columns")),
        None if !of.windows(2).all(|w| w[0] == w[1]) => Some(anyhow::anyhow!("nodes wrote into two tables named {table}: one took the other's name meanwhile")),
        None => None,
    };
    let checked = match refused {
        Some(e) => Err(e),
        None => crate::write::Checked::joined(wrote.iter_mut().map(|w| std::mem::take(&mut w.checked)).collect()),
    };
    let checked = match checked {
        Ok(c) => c,
        Err(e) => {
            let gone: Vec<(String, u64)> = wrote.into_iter().flat_map(|w| w.files).map(|f| (f.path, f.bytes)).collect();
            crate::tier::let_files_go(lake, gone);
            return Err(e);
        }
    };
    let columns = wrote.first().map(|w| w.columns.clone()).unwrap_or_default();
    Ok(crate::write::Written { columns, files: wrote.into_iter().flat_map(|w| w.files).collect(), checked, of: of.into_iter().next() })
}

tokio::task_local! {
    /// The statement asked to run across the cluster even where it may not pay (`/sql?spread=1`, `statement::run`): an
    /// `INSERT … SELECT` or `COPY … TO` it runs is spread then too however small (`writers`, `shuffled_insert`), as its
    /// query alone would be (`query`'s `force`).
    pub static SPREAD: bool;
}

/// Whether the statement running asked to spread (`SPREAD`).
fn forced() -> bool { SPREAD.try_with(|forced| *forced).unwrap_or(false) }

/// `insert`'s query shuffled (`shuffle`), its members writing its last step's rows into `table`'s folder (`write_last`),
/// each part with a block of row ids of its own: their columns and files, for the leader to record in one commit. None:
/// it is written from here: one node, nothing to split, a plan whose coordinator does more than gather what its members
/// wrote (a final ORDER BY, LIMIT or aggregate: `writable`), or it wouldn't pay (`guard`, as for a query) unless the
/// statement asked to spread.
#[allow(clippy::too_many_arguments)]
async fn shuffled_insert(lake: &Lake, over: &Over, me: &str, sql: &str, table: &str, stamp: Option<(crate::log::Reserved, &crate::log::To)>, as_of: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<crate::write::Written>> {
    if over.live < 2 {
        return Ok(None);
    }
    let forced = forced();
    let Main { tables, main, .. } = match sliced(lake, over.live, sql, None, forced, scope).await? {
        Ok(m) => m,
        Err(why) => return Ok(refused(why)),
    };
    let nodes = &over.nodes[..];
    if over.fewer(lake) && nodes.len() < 2 {
        return Ok(refused(over.why_fewer()));
    }
    let guard = match forced {
        true => None,
        false => match crate::guard::slowest(lake, nodes, me).await {
            Some(link) => Some((link, reads(lake, &tables, scope).await?)),
            None => return Ok(refused(Why::LinkUnmeasured)),
        },
    };
    match shuffle(lake, nodes, me, sql, None, false, &tables, &main, guard, Some((table, stamp)), as_of, scope).await? {
        Some(Out::Written(w)) => Ok(Some(w)),
        Some(Out::Rows(_)) => bail!("an INSERT's shuffle answered rows"),
        None => Ok(None),
    }
}

/// Whether a shuffled `INSERT`'s members may write its last step's rows themselves (`Shuffle::write`): its coordinator only
/// gathers them (no cut: its members run all of it; or a merge of their partitions at its top), so the rows they write
/// are its rows. A final ORDER BY, LIMIT or aggregate on the coordinator: no.
fn writable(job: &Job) -> bool {
    !job.whole && job.cut.as_ref().is_none_or(|c| Arc::ptr_eq(c, &job.plan) && c.name() == "CoalescePartitionsExec") // (whole: each would write them all)
}

/// This node's share of an `INSERT`, written into the table's folder: its files.
pub async fn insert_share(lake: &Lake, s: &Slice, table: &str, stamp: Option<crate::log::Reserved>, scope: &crate::rights::Scope) -> Result<crate::write::Written> {
    crate::learned::given(lake, &s.learned, crate::ext::scope(true, async {
        crate::ext::prime(lake, &s.ext, scope).await?;
        let (ctx, _) = shared(lake, s, scope).await?;
        // (out of memory, once more frugally, as `write::write_files` does: this share's files are never recorded by the first try)
        crate::query::frugally(&lake.node, &ctx, |ctx| async move {
            crate::write::in_order(&ctx); // (planned again, its partitions writing in the order rows come)
            let df = crate::engine::sql(&ctx, &s.sql).await?;
            crate::write::write_rows(lake, &ctx, table, df, stamp).await
        }).await
    }))
    .await
}

/// The coordinator's last step: the plan above `cut`, over everyone's results — read back a piece
/// at a time, so what the nodes sent never has to fit in its memory at once. No cut: they are the
/// results. With the plan it ran (EXPLAIN ANALYZE's "Plan with Metrics": `explained`).
async fn finished(ctx: &SessionContext, plan: &Arc<dyn ExecutionPlan>, cut: Option<&Arc<dyn ExecutionPlan>>, parts: Vec<Spill>) -> Result<(Vec<RecordBatch>, Arc<dyn ExecutionPlan>)> {
    let schema = cut.map_or_else(|| plan.schema(), |c| c.children()[0].schema());
    ensure!(parts.iter().filter_map(|s| s.schema()).all(|s| s.fields() == schema.fields()), "nodes planned the query differently: {:?} / {:?}", schema, parts.iter().filter_map(|s| s.schema()).find(|s| s.fields() != schema.fields()));
    // A merge of sorted runs takes each node's partitions as they are; anything else reads them
    // as one partition, in node order, so the rows are combined in the same order every time.
    let parts = match cut.is_some_and(|c| c.name() == "SortPreservingMergeExec") {
        true => parts.into_iter().map(|s| crate::spill::chain(vec![s], schema.clone())).collect(),
        false => vec![crate::spill::chain(parts, schema.clone())],
    };
    let input = Arc::new(StreamingTableExec::try_new(schema, parts, None, [], false, None)?) as Arc<dyn ExecutionPlan>;
    // (an answer with no rows still has its columns, typed as its plan runs them, as one run here has: `engine::kept`)
    let Some(cut) = cut else { return Ok((crate::engine::kept(crate::query::collect(input.clone(), ctx.task_ctx()).await?, &input), input)) };
    let plan = crate::optimize::execs_down(plan.clone(), &mut |p| Ok(if Arc::ptr_eq(&p, cut) { Transformed::yes(replace_children_if_necessary(p, vec![input.clone()])?) } else { Transformed::no(p) }))?.data;
    Ok((crate::engine::kept(crate::query::collect(plan.clone(), ctx.task_ctx()).await?, &plan), plan))
}

/// What a part ran, with each operator's metrics, as EXPLAIN ANALYZE shows it (and its estimates, which
/// `explain::expected` makes readable, as on one node).
fn shown(plan: &Arc<dyn ExecutionPlan>) -> String {
    datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan.as_ref()).set_show_statistics(true).indent(false).to_string()
}

/// `reply` with what its part ran (`shown`) as its fourth line (JSON), when its slice was asked for it (`Slice::analyze`).
fn with_shown(reply: String, analyze: bool, plan: &Arc<dyn ExecutionPlan>) -> Result<String> {
    if !analyze {
        return Ok(reply);
    }
    let pad = "\n".repeat(3 - reply.split('\n').count().min(3)); // (its first three lines, as `answered` reads them)
    Ok(format!("{reply}{pad}\n{}", serde_json::to_string(&shown(plan))?))
}

/// What a reply's part ran (its fourth line: `with_shown`), if it says.
fn ran(reply: &str) -> Option<String> { serde_json::from_str(reply.splitn(4, '\n').nth(3)?).ok() }

/// What a member's part of a spread EXPLAIN ANALYZE ran (`once`): (step, member, its `plan_type`, its plan), kept in the
/// lake's shuffles (`Held::ran`) by its shuffle's id until its run takes them (`run`).
type Ran = (usize, usize, String, String);

/// EXPLAIN ANALYZE's answer for a query spread over the members (step 11.2), in the shape of DataFusion's: the
/// coordinator's finish as "Plan with Metrics", then what each member's part ran (`ran_by`: its `plan_type`, its plan).
fn explained(finish: &Arc<dyn ExecutionPlan>, ran_by: Vec<(String, String)>) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    let (types, plans): (Vec<String>, Vec<String>) = std::iter::once(("Plan with Metrics".to_string(), shown(finish))).chain(ran_by).unzip();
    Ok(vec![RecordBatch::try_from_iter_with_nullable([("plan_type", Arc::new(StringArray::from(types)) as ArrayRef, false), ("plan", Arc::new(StringArray::from(plans)) as ArrayRef, false)])?])
}

/// The whole entry of a part's table, as this member reads it: an `ext:` name's as `ext::meta` reads it; a lake table's at the
/// metadata its parts were dealt from (`Part::pointer`), so every member plans alike whatever its own entry says by now; with
/// none, as `table_formats::current` reads a table another format keeps.
pub(crate) async fn whole_of(lake: &Lake, p: &Part, scope: &crate::rights::Scope) -> Result<Arc<TableMeta>> {
    if crate::ext_names::is(&p.table) {
        return Ok(Arc::new(crate::ext::meta(lake, &p.table, scope).await?.context("no table")?));
    }
    let entry = lake.cat.meta(&table_key(&p.table)).await?.context("no table")?;
    match &p.pointer {
        Some(ptr) => {
            // (a table dropped and made again since the deal: its folder is another, and its parts are not its own)
            if !ptr.starts_with(&format!("data/{}/", entry.folder(&p.table))) {
                return Err(crate::query::gone_since(&p.table));
            }
            crate::table_formats::at_pointer(lake, &p.table, &entry, ptr, scope).await
        }
        None if entry.kept_by().is_some() => crate::table_formats::current(lake, &p.table, &entry, scope).await,
        None => Ok(entry),
    }
}

/// A table's parts dealt over `n` members, as the coordinator deals them (`ext::meta`, then `deal`).
#[cfg(test)]
pub(crate) async fn dealt(lake: &Lake, table: &str, n: usize, scope: &crate::rights::Scope) -> Result<Vec<Part>> {
    let meta = crate::ext::meta(lake, table, scope).await?.context("no table")?;
    deal(lake, &meta, table, n).await
}

/// The rows one part reads of `sql`: its slice as a member plans it (`plan`), collected.
#[cfg(test)]
pub(crate) async fn part_rows(lake: &Lake, sql: &str, part: Part, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    let tables = vec![part.table.clone()];
    let ext = crate::ext::of(lake, &tables, scope).await?;
    let s = Slice { parts: vec![part], partitions: 2, ..Slice::of(lake, sql, &tables, &ext, lake.visible()) };
    let (ctx, plan) = plan(lake, &s, scope).await?;
    Ok(datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?)
}

/// The rows of `sql` as `n` members read them: each its part of the biggest append table and the first the log's, dealt as `query` deals
/// them, with `between` before the members plan their parts (`planned` false), or after they planned and before they read.
#[cfg(test)]
pub(crate) async fn dealt_rows(lake: &Lake, sql: &str, n: usize, planned: bool, between: impl std::future::Future<Output = ()>, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    let nodes: Vec<String> = (0..n).map(|i| format!("n{i}")).collect();
    let main = sliced(lake, n, sql, None, true, scope).await?.map_err(|why| anyhow::anyhow!("not spread: {why}"))?;
    let mut slices = shares(lake, &nodes, sql, None, false, &main, scope).await?;
    slices.push(Slice { parts: vec![Part { table: main.main.clone(), tail: Some((main.meta.tiered, slices[0].upto)), purged: main.meta.purged(), ..Default::default() }], ..slices[0].clone() });
    // (as a member gets each)
    let slices = slices.iter().map(|s| Ok(serde_json::from_str(&serde_json::to_string(s)?)?)).collect::<Result<Vec<Slice>>>()?;
    let mut between = Some(between);
    if let Some(between) = between.take_if(|_| !planned) {
        between.await;
    }
    let mut plans = vec![];
    for s in &slices {
        plans.push(plan(lake, s, scope).await?);
    }
    if let Some(between) = between {
        between.await;
    }
    let mut rows = vec![];
    for (ctx, plan) in plans {
        rows.extend(datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?);
    }
    Ok(rows)
}

/// The tables of this lake a query reads that aren't sliced, as this node sees them now.
async fn whole(lake: &Lake, tables: &[String], sliced: &[&str], scope: &crate::rights::Scope) -> Result<Vec<(String, TableMeta)>> {
    let mut out = vec![];
    for t in tables.iter().filter(|t| !sliced.contains(&t.as_str())) {
        if let Some(meta) = crate::ext::meta(lake, t, scope).await? {
            out.push((t.clone(), meta));
        }
    }
    Ok(out)
}

/// The bytes of the tables a query reads (`guard.rs`: what a query's time goes with).
pub async fn reads(lake: &Lake, tables: &[String], scope: &crate::rights::Scope) -> Result<u64> {
    let mut bytes = 0;
    for t in tables {
        bytes += crate::ext::meta(lake, t, scope).await?.map_or(0, |m| size(&m).1);
    }
    Ok(bytes)
}

/// What `sql` reads, in bytes (0 if it isn't one query).
pub async fn reads_sql(lake: &Lake, sql: &str, tree: Option<&crate::context::Parsed>, scope: &crate::rights::Scope) -> Result<u64> {
    match read(lake, sql, tree).await? {
        Some(tables) => reads(lake, &tables, scope).await,
        None => Ok(0),
    }
}

/// A table's (files, bytes): its inline files and its sealed manifests. No fewer bytes than `ROW` a row: numbers in order pack
/// to almost nothing (ADR-097), and a hundred million of them in 10 MB of files are no small table to read on one node, nor
/// one for every node to read whole and join.
fn size(meta: &TableMeta) -> (usize, u64) {
    let (sealed, (rows, bytes)) = (meta.sealed.clone().unwrap_or_default(), totals(meta));
    (sealed.files as usize + meta.files.len(), bytes.max(rows * ROW))
}

/// The bytes a row counts for at least (`size`): a number, decoded.
const ROW: u64 = 8;

/// A table's (rows, bytes) as the catalog has them (the log tail not counted).
fn totals(meta: &TableMeta) -> (u64, u64) {
    let sealed = meta.sealed.clone().unwrap_or_default();
    let of = |sealed: u64, each: fn(&DataFile) -> u64| sealed + meta.files.iter().map(each).sum::<u64>();
    (of(sealed.rows, |f| f.rows), of(sealed.bytes, |f| f.bytes))
}

/// A table's manifests and files dealt over `n` nodes, oldest first (so a time range spreads over
/// all of them) and by size: each goes to whichever node has the fewest bytes so far. Files are
/// rarely the same size — a merged one against the last hour's — and round-robin would leave one
/// node reading twice what another does. Too few manifests to go round: their files are dealt
/// instead. A table of files outside the lake whose reader takes byte ranges is dealt as its format splits it
/// (`splits`, step 11.9): a big file goes by ranges to several members, not whole to one. So is a big file of the
/// lake's own (`cut`, step 11.12a): its ranges dealt in turn, so the rows a filter keeps of it spread over the members.
async fn deal(lake: &Lake, meta: &TableMeta, table: &str, n: usize) -> Result<Vec<Part>> {
    let least = crate::optimize::config(Default::default()).options().optimizer.repartition_file_min_size as u64;
    if let Some(spec) = meta.ext.as_ref().filter(|s| crate::ext::ranged(s)) {
        let mut parts = vec![Part { table: table.into(), purged: meta.purged(), pointer: pointer(table, meta), ..Default::default() }; n];
        deal_out(&mut parts, &mut vec![0; n], splits(&spec.format, meta, n, least).into_iter());
        return Ok(parts);
    }
    let mut manifests = crate::manifest::list(lake, meta).await?;
    let mut files = vec![];
    if manifests.len() < 4 * n {
        for m in manifests.drain(..) {
            files.extend(crate::manifest::files(lake, &m).await?);
        }
    }
    files.extend(meta.files.iter().cloned());
    let (mut parts, mut load) = (vec![Part { table: table.into(), purged: meta.purged(), pointer: pointer(table, meta), ..Default::default() }; n], vec![0u64; n]);
    deal_manifests(&mut parts, &mut load, manifests);
    let cuts = meta.ext.is_none() && meta.key.is_empty() && !meta.changed; // (an append table's: read plain, `query::Pruned`)
    deal_out(&mut parts, &mut load, files.into_iter().flat_map(|f| cut(f, n, least, cuts)));
    Ok(parts)
}

/// `splits` dealt over `parts`, in order, each to whichever has the fewest bytes so far (`load`, the bytes each has): a
/// file whole, or a range of one, the file listed once in the part.
fn deal_out(parts: &mut [Part], load: &mut [u64], splits: impl Iterator<Item = crate::table_formats::Split>) {
    for s in splits {
        let i = lightest(load);
        load[i] += s.bytes().max(1);
        let p = &mut parts[i];
        match s.range {
            None => p.files.push(s.file),
            Some(_) => {
                if !p.files.iter().any(|f| f.path == s.file.path) {
                    p.files.push(s.file.clone());
                }
                p.splits.push(s);
            }
        }
    }
}

/// The node with the fewest bytes so far (`load`), the first of them: every node deals alike.
fn lightest(load: &[u64]) -> usize {
    load.iter().enumerate().min_by_key(|(i, b)| (**b, *i)).expect("a node").0
}

/// A table's manifests dealt over `parts`, each to whichever has the fewest bytes so far (`load`), as `deal_out` deals files.
fn deal_manifests(parts: &mut [Part], load: &mut [u64], manifests: Vec<Manifest>) {
    for m in manifests {
        let i = lightest(load);
        load[i] += m.bytes.max(1);
        parts[i].manifests.push(m);
    }
}

/// A lost member's `parts` cut into `k` shares, one for each live member that plays its scans: its tables sliced by a key's
/// ranges cut at the same keys within its range (`ranges::within`), every share listing all the files, of which its scan
/// prunes those outside its own range; a table dealt by size dealt again (`redealt`). None: its range can't be cut.
fn dealt_again(parts: &[Part], k: usize) -> Option<Vec<Vec<Part>>> {
    let ranged: Vec<&Part> = parts.iter().filter(|p| p.range.is_some()).collect();
    let cuts = if ranged.is_empty() { vec![] } else { crate::ranges::within(&ranged, k)? };
    let mut out: Vec<Vec<Part>> = vec![vec![]; k];
    for p in parts {
        match &p.range {
            Some(r) => {
                for (j, share) in out.iter_mut().enumerate() {
                    // (the tail too: each share reads the log through its range)
                    share.push(Part { range: Some(r.share(&cuts, j)), ..p.clone() });
                }
            }
            None => {
                for (share, d) in out.iter_mut().zip(redealt(p, k)) {
                    share.push(d);
                }
            }
        }
    }
    Some(out)
}

/// A part not sliced by a range, dealt over `k` copies of it as `deal` deals a table: its manifests and files by bytes, a
/// file its `splits` name by those splits only, any other whole. The tail goes to the first copy: only the coordinator's
/// part has one, and the coordinator is never lost, so a part dealt again has none to keep.
fn redealt(p: &Part, k: usize) -> Vec<Part> {
    let bare = Part { manifests: vec![], files: vec![], splits: vec![], tail: None, ..p.clone() };
    let mut parts = vec![bare; k];
    let mut load = vec![0u64; k];
    deal_manifests(&mut parts, &mut load, p.manifests.clone());
    let splits = p.files.iter().flat_map(|f| {
        let named: Vec<crate::table_formats::Split> = p.splits.iter().filter(|s| s.file.path == f.path).cloned().collect();
        if named.is_empty() { vec![crate::table_formats::Split { file: f.clone(), range: None }] } else { named }
    });
    deal_out(&mut parts, &mut load, splits);
    parts[0].tail = p.tail;
    parts
}

/// A file of the lake's own as `deal` deals it over `n` members: whole, or cut into byte ranges at its row groups, each
/// about `least` bytes or more (the size DataFusion cuts a file at on one node) and at most `4 n` of them, when it is at
/// least twice `least`, `n` is more than one and its table is read plain (`cuts`). Dealt whole, a big file sorted by a
/// column a filter keeps a window of was one member's work: TPC-DS q72's inventory, 6 files of 120 MB by date, a year of
/// which kept rows in 2, which went to 2 of 3 members (18.1 M rows, 9.0 M and none). A file with deleted rows or a
/// lineage isn't cut (its rows go by their place in the whole file), nor one of a format that reads no file by ranges.
///
/// A range reads the row groups whose first page starts in it (`parquet::groups_within`), so a range holds whole groups
/// (`starts`) and none is cut finer than they are: in equal ranges of `least`, TPC-H's lineitem (123 MB files of four
/// groups of a million rows) had its groups start in ranges 0, 3, 6 and 9 of twelve, every one dealt to the first member
/// (GCP 12-02, 3 nodes: q19 2.5 s spread, 1.5 s with the files dealt whole).
fn cut(f: DataFile, n: usize, least: u64, cuts: bool) -> Vec<crate::table_formats::Split> {
    let ranges = crate::file_formats::of(&f).is_ok_and(|ff| ff.ranges());
    if !(cuts && ranges && n > 1 && least > 0 && f.lineage.is_none() && f.deletes.is_empty()) {
        return vec![crate::table_formats::Split { file: f, range: None }];
    }
    let (starts, exact) = starts(&f);
    let (g, k) = (starts.len(), (starts.len() as u64).min(f.bytes / least).min(4 * n as u64) as usize);
    if k < 2 {
        return vec![crate::table_formats::Split { file: f, range: None }];
    }
    // (range j holds groups j g / k to (j + 1) g / k: cut at the first one's start, or between it and the one before
    // when the starts are guessed, so a guess off by under half a group still finds each group in its range)
    let at = |a: usize| if exact { starts[a] } else { (starts[a - 1] + starts[a]) / 2 };
    let cuts: Vec<u64> = std::iter::once(0).chain((1..k).map(|j| at(j * g / k))).chain(std::iter::once(f.bytes)).collect();
    cuts.windows(2).map(|w| crate::table_formats::Split { range: Some((w[0], w[1])), file: f.clone() }).collect()
}

/// Where `f`'s row groups start, and whether that is known (its `split_offsets`) or guessed: groups of as many rows as
/// the writer puts in one at most (`parquet::writer`: Parquet's default, unless a group reaches `ROW_GROUP_BYTES`
/// first), spread over its bytes as its rows are. A file of wide rows has more groups than that, so its ranges hold
/// several each; none is ever guessed bigger than it is.
fn starts(f: &DataFile) -> (Vec<u64>, bool) {
    let known = &f.split_offsets;
    if known.len() > 1 && known.windows(2).all(|w| w[0] < w[1]) && known.iter().all(|&o| o < f.bytes) {
        return (known.clone(), true);
    }
    let per = datafusion::parquet::file::properties::DEFAULT_MAX_ROW_GROUP_ROW_COUNT as u128;
    let g = (f.rows as u128).div_ceil(per).max(1);
    ((0..g).map(|i| (i * per * f.bytes as u128 / (f.rows as u128).max(1)) as u64).collect(), false)
}

/// An outside table's files as its format cuts them (`table_formats::splits`) for `n` members: about four splits a
/// member, so that dealing them by size evens the members out, but none under `least` bytes (`deal`: the size DataFusion
/// cuts a file at on one node, `repartition_file_min_size`), so a file smaller than that is read whole.
fn splits(format: &str, meta: &TableMeta, n: usize, least: u64) -> Vec<crate::table_formats::Split> {
    let total: u64 = meta.files.iter().map(|f| f.bytes).sum();
    crate::table_formats::splits(crate::table_formats::named(format), meta, total.div_ceil(4 * n.max(1) as u64).max(least))
}

/// This node's part of a query: a gather's partial result, or a shuffle step (with the plan's
/// shape, which every node must agree on). One list of batches per partition, order kept.
pub async fn stage(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<(String, Vec<Spill>)> {
    if let Some(sh) = &s.shuffle {
        return step(lake, s, sh, scope).await;
    }
    let (ctx, plan) = plan(lake, s, scope).await?;
    let top = find_cut(&plan).context("no single-stage plan")?.children()[0].clone();
    let parts = drain(&top, stage_ctx(&ctx), &s.job(), "out", &lake.node).await?;
    Ok((with_shown(String::new(), s.analyze, &top)?, parts))
}

/// The task context a stage runs with: what it hands on goes to other nodes, so a partial GROUP BY there hands its rows on
/// as they are only past DataFusion's own 80% as many groups as rows, not the 30% a query on one node takes
/// (`optimize::SKIP_PARTIAL`), where rows not grouped would cross the network as up to 3.3 times as many rows as groups
/// (11-03 audit M4: #410 measured one node only). A share the user set (`PONDRA_SQL_OPTIONS`) stays theirs.
fn stage_ctx(ctx: &SessionContext) -> Arc<datafusion::execution::TaskContext> {
    let task = datafusion::execution::TaskContext::from(ctx);
    let mut config = task.session_config().clone();
    if let Some(f) = config.get_extension::<StepFilters>() {
        config.options_mut().optimizer.enable_join_dynamic_filter_pushdown = f.0; // (a step's joins fill the filters `filtered` gave them)
    }
    let e = &mut config.options_mut().execution;
    if e.skip_partial_aggregation_probe_ratio_threshold == crate::optimize::SKIP_PARTIAL {
        e.skip_partial_aggregation_probe_ratio_threshold = 0.8;
    }
    Arc::new(task.with_session_config(config))
}

/// Every partition of `plan` run into a bucket of its own: what this node passes on, held in
/// memory while it is small and the node's memory lets it, and on this node's disk beyond, so a stage's result isn't
/// bounded by memory (`spill.rs`, `Buckets`). Its buckets are node `here`'s: in its folder, counted into its counters.
async fn drain(plan: &Arc<dyn ExecutionPlan>, ctx: Arc<datafusion::execution::TaskContext>, job: &str, name: &str, here: &NodeState) -> Result<Vec<Spill>> {
    let dir = crate::spill::dir(job, here)?;
    let runs = (0..plan.output_partitioning().partition_count()).map(|p| {
        let (plan, ctx, dir) = (plan.clone(), ctx.clone(), dir.clone());
        let name = format!("{name}-{p}");
        async move {
            let mut spill = crate::spill::Buckets::new(vec![Spill::new(dir, name.clone(), &here.metrics)], format!("shuffle bucket {name}"), ctx.memory_pool());
            let mut rows = plan.execute(p, ctx)?;
            while let Some(b) = futures::StreamExt::next(&mut rows).await {
                spill.push(0, b?)?;
            }
            Ok::<_, anyhow::Error>(spill.into_inner().pop().expect("its one bucket"))
        }
    });
    futures::future::try_join_all(runs).await
}

/// `f`, a part of the query on `node`, its time in the statement's trace (`history::span`).
async fn timed<T>(what: impl Into<String>, node: &str, f: impl std::future::Future<Output = T>) -> T {
    let began = crate::clock::Instant::now();
    let out = f.await;
    crate::history::span(what, node, began);
    out
}

/// Another node's share, streamed onto this node's disk piece by piece: the plan's shape first,
/// then how many buckets follow, then each bucket's piece count and its pieces, node `here`'s (this one's).
async fn remote(node: &str, s: &Slice, here: &NodeState) -> Result<(String, Vec<Spill>)> {
    while_answers(here, node, ran_by(node, s, here)).await // (a member frozen mid-step fails it: 11.5d)
}

/// `remote`'s step, asked of `node` and its reply read back.
async fn ran_by(node: &str, s: &Slice, here: &NodeState) -> Result<(String, Vec<Spill>)> {
    let res = crate::calls::call(here, node, crate::calls::Call::json("/cluster/stage", s)?).await?;
    if !res.ok() {
        // (the node's SQLSTATE is kept, as the leader's is for a follower's write: a step out of disk (53100) is told
        // apart from one that failed, and is not run again)
        let code = res.sqlstate.as_deref().and_then(crate::codes::received);
        let said = format!("{node}: {}", res.text().await?);
        return Err(match code {
            Some(code) => crate::codes::coded(code, said),
            None => anyhow::anyhow!("{said}"),
        });
    }
    // (named for the node, the part it ran and the try, so a stand-in's part and a later try never write over another's)
    let (part, tried) = s.shuffle.as_ref().map_or((0, String::new()), |sh| (sh.me, format!("{}{}", sh.step, sh.tried())));
    read_reply(res, &s.job(), &format!("from-{}-{part}-{tried}", node.replace(':', "_")), here).await
}

/// A GET of `path` from member `host`, as node `here` (its take of a bucket, its drop of a shuffle, its probe of one gone).
pub(crate) async fn get(here: &NodeState, host: &str, path: String) -> Result<crate::calls::Reply> { crate::calls::call(here, host, crate::calls::Call::get(path)).await }

/// A `reply` read back onto node `here`'s disk (this one's), a piece at a time, counted into its counters.
async fn read_reply(res: crate::calls::Reply, job: &str, name: &str, here: &NodeState) -> Result<(String, Vec<Spill>)> {
    read_framed(res.stream(), job, name, here).await
}

/// What `reply` framed, read back from `body` onto node `here`'s disk: a reply, or a shuffle's pieces (`pieces`).
async fn read_framed(body: impl futures::Stream<Item = Result<bytes::Bytes>> + Unpin, job: &str, name: &str, here: &NodeState) -> Result<(String, Vec<Spill>)> {
    let mut frames = crate::spill::Frames::new(body);
    let shape = String::from_utf8(frames.next().await?.context("an empty reply")?)?;
    let (dir, mut parts) = (crate::spill::dir(job, here)?, vec![]);
    for p in 0..frames.count().await? {
        let pieces = frames.count().await?;
        parts.push(Spill::take(dir.clone(), format!("{name}-{p}"), &mut frames, pieces, &here.metrics).await?);
    }
    Ok((shape, parts))
}

/// A stage's reply as it goes on the wire (`remote` reads it back). `keep` is held until the stream ends or drops: a stage's
/// `done` frees what it spilled once sent (a shuffle passes none, because its buckets are kept for a step that has to be run
/// again), and a spread part's mark (`Drain::part`) counts until its answer is sent.
pub fn reply(shape: &str, parts: Vec<Spill>, keep: impl Send + 'static) -> impl futures::Stream<Item = Result<Vec<u8>, std::io::Error>> {
    use crate::spill::frame;
    use futures::StreamExt;
    let head = vec![Ok(frame(shape.as_bytes())), Ok(frame(&(parts.len() as u32).to_le_bytes()))];
    let body = parts.into_iter().map(|s| futures::stream::once(std::future::ready(Ok(frame(&(s.count() as u32).to_le_bytes())))).chain(s.framed()));
    futures::stream::iter(head).chain(futures::stream::iter(body).flatten()).map(move |x| { let _keep = &keep; x })
}

/// The physical plan of the slice's query, its tables standing for just their parts.
async fn plan(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<(SessionContext, Arc<dyn ExecutionPlan>)> {
    // Files outside the lake as the coordinator listed them; it checked who may read them.
    crate::learned::given(lake, &s.learned, crate::ext::scope(true, async { crate::ext::prime(lake, &s.ext, scope).await.and(Ok(planned(lake, s, scope).await?)) })).await
}

async fn planned(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<(SessionContext, Arc<dyn ExecutionPlan>)> {
    let (ctx, df) = shared(lake, s, scope).await?;
    Ok((ctx, df.create_physical_plan().await?))
}

/// The slice's query, its tables standing for just their parts, planned in its session's time zone (`Slice::zone`): on a
/// member, which has no such session, as on its coordinator.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn shared<'a>(lake: &'a Lake, s: &'a Slice, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<(SessionContext, datafusion::prelude::DataFrame)>> {
    Box::pin(crate::set::in_zone(s.zone.clone(), shared_body(lake, s, scope)))
}

/// `shared`'s body, as its box polls it.
async fn shared_body(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<(SessionContext, datafusion::prelude::DataFrame)> {
    // (as the node's own: a query spreads only when its caller sees everything, `App::here_only_for`; as whoever runs the
    // nodes when it does, so a database attached here that signs in on its own is read as where it was asked: `users::across`)
    let own = crate::auth::Principal::node().scope;
    let node = if scope.operator() { scope } else { &own };
    // (the query is read once: from the parse handed down, or the text's own parse, made once here)
    let parse = s.tree.clone().map(std::sync::OnceLock::from).unwrap_or_default();
    let ctx = session_parsed(lake, &s.sql, &parse, node).await?;
    crate::hot::Seen::onto(&ctx, !s.own); // (the session is the node's own, whoever's query this is a part of)
    // The whole tables, log tails and changed rows (`{t}$deleted`) as the coordinator saw them:
    // this node must have seen the log that far.
    let mut hwm = lake.hwm.subscribe();
    let _ = tokio::time::timeout(Duration::from_secs(10), async { while lake.visible() < s.upto && hwm.changed().await.is_ok() {} }).await;
    ensure!(lake.visible() >= s.upto, "this node is behind the lake ({} < {})", lake.visible(), s.upto);
    let views = crate::query::stored_views(lake, &s.sql, false, node).await?;
    let text = views.iter().fold(s.sql.clone(), |t, (_, v)| format!("{t} {v}"));
    let (sys_cols, deleted) = crate::mentioned::columns(&text); // (as `session_for` decides: a query naming `_row_id`, its tables get their system columns)
    let sys = |m: TableMeta| if sys_cols { crate::sys::with_sys(&m) } else { m };
    {
        for (t, meta) in &s.whole {
            let meta = Arc::new(sys(meta.clone()));
            let mut inner = crate::query::named(&ctx, crate::query::table_view_once(lake, &ctx, t, meta.clone(), Some(s.upto), s.known(t), scope).await?, &meta, deleted)?;
            if let Some(h) = &meta.history {
                inner = crate::views::history_view(&ctx, inner, h, sys_cols).await?; // (as `session_for` reads it)
            }
            ctx.deregister_table(table_ref(t))?;
            ctx.register_table(table_ref(t), Arc::new(WholeTable { inner, name: t.clone(), rows: totals(&meta).0 }))?;
        }
    }
    {
        let state = ctx.state_ref();
        let mut state = state.write();
        if s.shuffle.is_some() {
            let joins = state.config().options().optimizer.enable_join_dynamic_filter_pushdown;
            state.config_mut().set_extension(Arc::new(StepFilters(joins)));
        }
        if let Some(at) = chrono::DateTime::from_timestamp_micros(s.began).filter(|_| s.began > 0) {
            state.config_mut().set_extension(Arc::new(crate::engine::Began(at)));
        }
        let o = state.config_mut().options_mut();
        if s.partitions > 0 {
            o.execution.target_partitions = s.partitions;
        }
        // Always aggregate before the exchange: partial results cross the network, so passing
        // raw rows through (DataFusion's shortcut for high-cardinality groups) would ship the table.
        o.execution.skip_partial_aggregation_probe_rows_threshold = usize::MAX;
        if let Some(sh) = &s.shuffle {
            // (a join's filter would reach a scan of an earlier step; `set`: the join's own switch too. Each step offers its own
            // joins' filters to its own scans when it runs: `StepFilters`)
            o.set("datafusion.optimizer.enable_dynamic_filter_pushdown", "false")?;
            match sh.how {
                // (a join may build one table, and a side of it spread over the nodes is sent whole to each: `hashed_big`)
                How::Ranged | How::Broadcast => _ = o.extensions.insert(Spreading { nodes: sh.nodes.len() }),
                // Every join shuffles both sides (a broadcast side, if sliced, would be partial).
                _ => (o.optimizer.hash_join_single_partition_threshold, o.optimizer.hash_join_single_partition_threshold_rows) = (0, 0),
            }
        }
    }
    for p in &s.parts {
        let (after, upto) = p.tail.unwrap_or((0, 0)); // (0, 0): no tail
        // The whole table's facts (its schema, manifests, ranges and statistics), not this slice's: every node has to plan
        // the query alike. A table of the lake is the catalog's entry (kept per version); an ext table's is made here.
        let whole: Arc<TableMeta> = whole_of(lake, p, scope).await?;
        if s.stood.iter().any(|x| x.table == p.table && x.of != whole.itself(&p.table)) {
            return Err(crate::query::gone_since(&p.table)); // (its columns and ranges are another table's: the query runs where it was asked)
        }
        let deleted_rows = match s.known(&p.table) {
            Some(known) => known,
            None => crate::query::stands(lake, &p.table, &whole).await?,
        };
        let facts = match crate::ext_names::is(&p.table) {
            true => Arc::new(crate::query::facts_once(lake, &whole, sys_cols).await?),
            false => crate::query::facts(lake, &whole, sys_cols).await?,
        };
        let base = match sys_cols {
            true => Arc::new(crate::sys::with_sys(&whole)),
            false => whole,
        };
        let share = Some(totals(&base));
        let logged = crate::query::mostly_logged(lake, &p.table, &base, &facts, Some(s.upto)).await?;
        let purges = if p.purged > 0 { vec![(p.purged, 0)] } else { vec![] };
        // (a range's column is a stored name, as the files and the slice's scan know it: `ranges::named`)
        let meta = Arc::new({ let mut entry = (*base).clone(); entry.files = p.files.clone(); entry.tiered = after; entry.purges = purges; entry });
        let pruned = Pruned { lake: lake.arc(), name: p.table.clone(), meta: meta.clone(), facts, manifests: Some(p.manifests.clone()), upto: Some(upto), at: Some(s.upto), share, range: p.range.clone(), own: Default::default(), scope: scope.clone(), deleted: deleted_rows, splits: (!p.splits.is_empty()).then(|| p.splits.clone()), logged };
        let table = crate::query::named(&ctx, Arc::new(pruned), &meta, deleted)?;
        ctx.deregister_table(table_ref(&p.table))?;
        ctx.register_table(table_ref(&p.table), table)?;
    }
    crate::query::register_views(&ctx, crate::query::stored_views(lake, &s.sql, false, node).await?, &[], vec![], true, false).await?; // (over the shares)
    let df = crate::engine::sql_from(&ctx, &s.sql, parse.get(), &[]).await?; // (its columns noted: a spread read's and a spread write's too)
    Ok((ctx, df))
}

/// The exchange whose input is the per-partition part of the plan: the first exchange on the
/// plan's single path down, with no other exchange below it.
fn find_cut(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let exchange = |p: &Arc<dyn ExecutionPlan>| gathers(p) || p.name() == "RepartitionExec" && !matches!(p.output_partitioning(), Partitioning::RoundRobinBatch(_));
    fn any(p: &Arc<dyn ExecutionPlan>, f: &dyn Fn(&Arc<dyn ExecutionPlan>) -> bool) -> bool { f(p) || p.children().into_iter().any(|c| any(c, f)) }
    match plan.children()[..] {
        [child] if exchange(plan) && !any(child, &exchange) => Some(plan.clone()),
        [child] => find_cut(child),
        _ => None,
    }
}

fn gathers(p: &Arc<dyn ExecutionPlan>) -> bool { matches!(p.name(), "CoalescePartitionsExec" | "SortPreservingMergeExec") }

fn hashed(p: &Arc<dyn ExecutionPlan>) -> bool { p.name() == "RepartitionExec" && matches!(p.output_partitioning(), Partitioning::Hash(..)) }

// ---------------------------------------------------------------- shuffles

/// Run `sql` as a shuffle, or None if its plan can't be split that way. A node that drops out is
/// left out and the shuffle runs again (its buckets went with it, so there is nothing to resume);
/// with too few nodes left for that, the query runs here instead. With `write`, its members write its rows into that
/// table's folder (`shuffled_insert`).
#[allow(clippy::too_many_arguments)]
async fn shuffle(lake: &Lake, nodes: &[String], me: &str, sql: &str, tree: Option<&crate::context::Parsed>, analyze: bool, tables: &[String], main: &str, guard: Option<(crate::guard::Link, u64)>, write: Option<(&str, Option<(crate::log::Reserved, &crate::log::To)>)>, as_of: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<Out>> {
    let mut live: Vec<String> = nodes.to_vec();
    for _ in 0..3 {
        let mine = live.iter().position(|n| n == me).context("not a member")?;
        let out = spread_once(lake, &live, mine, sql, tree, analyze, tables, main, guard, write, as_of, scope).await;
        let Err(e) = out else { return out };
        // (this node failing its own step, or too few nodes left: the query runs here instead)
        let Some(dead) = e.downcast_ref::<Dead>().map(|d| d.node).filter(|&d| live.len() > 2 && d != mine) else {
            return match e.downcast_ref::<Dead>() {
                Some(d) => {
                    eprintln!("shuffle: {d}; running the query here instead");
                    Ok(None)
                }
                None => Err(e),
            };
        };
        eprintln!("shuffle: {e:#}; running it again without that node");
        live.remove(dead);
    }
    Ok(None)
}

/// Tell each member of `nodes` but this one (`mine`) to open its part of a shuffle (`slices`, by member) now
/// (`open_early`), aside: none is waited for, and a member that couldn't plan its part early plans it as its first step
/// comes, as it would have.
fn open_early_everywhere(lake: &Lake, nodes: &[String], mine: usize, slices: &[Slice]) {
    for (n, s) in nodes.iter().zip(slices).enumerate().filter(|&(i, _)| i != mine).map(|(_, p)| p) {
        let (node, host, s) = (lake.node.clone(), n.clone(), Slice { tree: None, ..s.clone() }); // (its tree is never sent: no task holds it)
        let _ = lake.node.tasks.aside(crate::auth::caller(), async move { tokio::time::timeout(OPENS_WITHIN, ask::<_, ()>(&node, &host, "shuffle/open", &s)).await });
    }
}

/// How long a coordinator's word to open a shuffle early waits for its member's answer (`open_early_everywhere`).
const OPENS_WITHIN: Duration = Duration::from_secs(60);

/// `POST /cluster/shuffle/open`: shuffle part `s`'s job opened here now, none of its steps run, as its coordinator plans
/// its own part (`spread_once`): this node plans its part meanwhile, not once its first step comes. A step that comes
/// while it plans waits for it under the job's lock (`step`) and finds it open; a shuffle given up on is not opened.
pub async fn open_early(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<()> {
    let sh = s.shuffle.as_ref().context("a shuffle's part")?;
    let key = sh.key();
    let lock = opening(lake, &key)?;
    let _one = lock.lock().await;
    let open = held(lake, |held| {
        ensure!(!held.dropped.contains_key(&sh.id), "shuffle abandoned");
        Ok(held.jobs.contains_key(&key))
    })?;
    let opened = match open {
        Ok(false) => Job::open(lake, s, scope).await.map(|_| ()),
        other => other.map(|_| ()),
    };
    held(lake, |held| held.opening.remove(&key))?;
    opened
}

/// Forget shuffle `id` here, and tell members `others` to forget it: the nodes that kept its buckets let them go now. Its
/// run's end calls it (`Ends`). They are told aside, each given `GONE_AFTER`: a member frozen holds up neither the run's
/// error nor its run again (12-01 audit M4), and forgets the shuffle by itself once it goes stale (`gc`).
fn let_go<'a>(lake: &Lake, others: impl Iterator<Item = &'a String>, id: &str) {
    forget(lake, id);
    for n in others.cloned() {
        let (node, path) = (lake.node.clone(), format!("/cluster/shuffle?id={id}&exchange=0&to=0&drop=true"));
        let _ = lake.node.tasks.aside(crate::auth::caller(), async move { tokio::time::timeout(GONE_AFTER, get(&node, &n, path)).await }); // (as its run: it reads no table)
    }
}

/// What a shuffle's run leaves on its members, let go of at the run's end however it ends (12-01 audit M6): `run` ends it
/// (`ended`), and a run dropped before its end (a client's cancel, a statement timeout) ends it as it drops, so no member
/// keeps its job, its kept buckets or its spill until they go stale (`gc`: ten minutes for a job not done), and its pieces
/// in the store don't stay there for ever.
struct Ends<'a> {
    lake: &'a Lake,
    nodes: &'a [String],
    mine: usize,
    id: &'a str,
    pieces: Option<Arc<dyn pieces::Pieces>>, // (None: ended)
    also: Mutex<Vec<usize>>, // (the members to tell too when it answered: `also`)
}

impl Ends<'_> {
    /// Member `i` is to be told to forget the shuffle at its end too, however it ends: one stood in for (a member gone, its
    /// part's job, its buckets and its spill would otherwise wait ten minutes for the sweep, if it comes back), or a live
    /// member that plays one of its shares (a share's job, whose last step never runs, would wait as long on its host).
    fn also(&self, i: usize) { self.also.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(i) }

    /// The others told to forget the shuffle: every one when it failed or was dropped; when it answered, those `also` names
    /// (the others' jobs are done, and go with their sweep in half a minute, kept meanwhile for a step run again).
    fn others(&self, answered: bool) -> Vec<&String> {
        let also = self.also.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.nodes.iter().enumerate().filter(|&(i, _)| i != self.mine && (!answered || also.contains(&i))).map(|(_, n)| n).collect()
    }

    /// The run's end, reached (`answered`: it answered): let go, its pieces in the store deleted before the run answers.
    async fn ended(mut self, answered: bool) {
        let_go(self.lake, self.others(answered).into_iter(), self.id);
        if let Some(pieces) = &self.pieces {
            pieces.gone(self.id).await;
        }
        self.pieces = None;
    }
}

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        // (dropped before its end: let go now, its pieces in the store deleted aside. Not with no runtime left: the node
        // goes with it)
        let Some(pieces) = self.pieces.take().filter(|_| tokio::runtime::Handle::try_current().is_ok()) else { return };
        let_go(self.lake, self.others(false).into_iter(), self.id);
        let id = self.id.to_string();
        let _ = self.lake.node.tasks.aside(crate::auth::caller(), async move { pieces.gone(&id).await });
    }
}

/// Whether a shuffle's members open their parts early (`open_early_everywhere`), planned while its coordinator plans its own,
/// not once their first step comes. Not for a write's, nor where the pieces go through the store or its steps run one after
/// another; nor where the query has run both ways and stays on one node (`guard::settled`): its spread wouldn't pay
/// (`Job::pays`), and the members' plans would be wasted. A spread that is `forced` (no guard: `/sql?spread=1`) runs whatever
/// the guard learned, so it opens early too: without the word each member planned once its first step came, the
/// coordinator's plan and theirs one after the other (TPC-DS q64, SF1, 3 local nodes, 12-10: 354 ms forced against 292 ms
/// opened early).
fn opens_early(lake: &Lake, sql: &str, forced: bool, write: bool) -> bool {
    !write && !lake.node.pieces_in_store && !lake.node.shuffles_stepped && !stays_here(lake, sql, forced)
}

/// Whether query `sql` stays on this node, its spread not planned: it ran both ways here and spreading it didn't pay
/// (`guard::settled`), and it isn't `forced` (`/sql?spread=1`). Planned anyway, its spread was made only for `Job::pays`
/// to turn it down, and then the query was planned again to run here: TPC-DS q64's spread plan took 120 ms of its 150 ms
/// on one node (SF1, 3 local nodes, 12-12).
fn stays_here(lake: &Lake, sql: &str, forced: bool) -> bool { !forced && crate::guard::settled(lake, sql) == Some(false) }

/// Whether the current session's settings keep what it runs to its node: DataFusion's own, which no slice carries
/// (`set::any`), and its time zone (`Slice::zone`) until the lake is at `format::ZONES`, whose every node reads it there.
pub async fn keeps_session(lake: &Lake) -> bool {
    crate::set::any() || (crate::set::zone().is_some() && !crate::format::at_zones(&lake.cat).await)
}

/// One attempt, planned each way in turn (`How`) until one splits correctly — and pays (`guard`:
/// the ways after it move more). Keyed tables, and tables of attached lakes, are always read whole.
#[allow(clippy::too_many_arguments)]
async fn spread_once(lake: &Lake, nodes: &[String], mine: usize, sql: &str, tree: Option<&crate::context::Parsed>, analyze: bool, tables: &[String], main: &str, guard: Option<(crate::guard::Link, u64)>, write: Option<(&str, Option<(crate::log::Reserved, &crate::log::To)>)>, as_of: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<Out>> {
    let mut began = crate::clock::Instant::now(); // (the slices' and the plan's times, in the statement's trace)
    let ext = crate::ext::of(lake, tables, scope).await?;
    let slice = Slice { analyze, own: scope.nodes_own(), tree: tree.cloned(), ..Slice::of(lake, sql, tables, &ext, 0) };
    // (a write's: what each member's part writes, with a block of row ids of its own, as a split INSERT's shares take them)
    let mut writes: Vec<Option<Write>> = vec![None; nodes.len()];
    if let Some((table, stamp)) = write {
        for (i, w) in writes.iter_mut().enumerate() {
            let stamp = match stamp {
                Some((r, to)) => Some(crate::log::Reserved { block: if i == 0 { r.block } else { to.block().await? }, ..r }),
                None => None,
            };
            *w = Some(Write { table: table.to_string(), stamp });
        }
    }
    for how in [How::Ranged, How::Broadcast, How::Partitioned, How::Sliced] {
        let upto = as_of.unwrap_or_else(|| lake.visible()); // (each try as of the latest, unless `insert` names a commit)
        // Its append tables (the biggest first), as of now.
        let mut appends: Vec<(String, TableMeta)> = vec![];
        for t in tables {
            if let Some(meta) = crate::ext::meta(lake, t, scope).await?.filter(sliceable) {
                appends.insert(if t == main { 0 } else { appends.len() }, (t.clone(), meta));
            }
        }
        // By ranges of a key, every table that has it, small ones too: a small table cut by the
        // same ranges meets a big one on the key where it is (else it is read whole, as below).
        let scheme = match how {
            How::Ranged => match crate::ranges::scheme(lake, sql, &appends, nodes.len()).await? {
                Some(s) => Some(s),
                None => {
                    refused::<()>("no key its biggest table's files hold narrow ranges of");
                    continue;
                }
            },
            _ => None,
        };
        let cut = |t: &String, meta: &TableMeta| how == How::Sliced || t == main || size(meta).1 >= broadcast_bytes() || scheme.as_ref().is_some_and(|s| s.columns.contains_key(t));
        let big: Vec<(String, TableMeta)> = appends.into_iter().filter(|(t, m)| cut(t, m)).collect();
        let id = uuid::Uuid::new_v4().to_string();
        let shuffle = |me: usize| Some(Shuffle { id: id.clone(), nodes: nodes.to_vec(), me, step: 0, how, splits: vec![], broadcasts: vec![], filters: vec![], again: false, in_store: lake.node.pieces_in_store, streamed: false, hosts: Hosts::default(), share: None, write: writes[me].clone(), placed: None });
        let mut slices: Vec<Slice> = (0..nodes.len()).map(|me| Slice { shuffle: shuffle(me), id: id.clone(), upto, ..slice.clone() }).collect();
        for (t, meta) in &big {
            let parts = match scheme.as_ref().filter(|s| s.columns.contains_key(t)) {
                Some(s) => crate::ranges::parts(lake, meta, t, s, nodes.len(), (meta.tiered, upto)).await?, // (every node reads the log tail through its range)
                None => deal(lake, meta, t, nodes.len()).await?.into_iter().enumerate().map(|(i, p)| Part { tail: (i == mine).then_some((meta.tiered, upto)), ..p }).collect(), // (the log tail here)
            };
            for (i, p) in parts.into_iter().enumerate() {
                slices[i].parts.push(Part { pointer: pointer(t, meta), ..p }); // (the ranges' parts too: the metadata they were dealt from)
            }
        }
        let sliced: Vec<&str> = slices[mine].parts.iter().map(|p| p.table.as_str()).collect();
        let whole = whole(lake, tables, &sliced, scope).await?;
        let stood = stood(lake, big.iter().chain(&whole).map(|(t, m)| (t, m))).await?;
        slices.iter_mut().for_each(|s| (s.whole, s.stood) = (whole.clone(), stood.clone()));
        // The members plan their parts while this node plans its own (`opens_early`): a plan is on the way of every spread query,
        // 20 to 120 ms of CPU for TPC-DS's at SF10 (local, 12-06).
        let early = opens_early(lake, sql, guard.is_none(), write.is_some());
        let others = || nodes.iter().enumerate().filter(|&(i, _)| i != mine).map(|(_, n)| n);
        crate::history::span("the slices", &nodes[mine], began);
        if early {
            open_early_everywhere(lake, nodes, mine, &slices);
        }
        let opened = timed("the plan", &nodes[mine], Job::open(lake, &slices[mine], scope)).await;
        began = crate::clock::Instant::now();
        if early && !matches!(opened, Ok(Some(_))) {
            let_go(lake, others(), &id); // (the members' jobs of it, opened early, go now)
        }
        if let Some(job) = opened? {
            let give_up = || match early {
                true => let_go(lake, others(), &id),
                false => forget(lake, &job.id),
            };
            if write.is_some() && !writable(&job) {
                give_up();
                return Ok(refused("its plan does more on its coordinator than gather what its members wrote"));
            }
            if guard.is_some_and(|(link, read)| !job.pays(lake, sql, link, read, nodes.len(), write.is_some())) {
                give_up();
                return Ok(refused("it wouldn't pay"));
            }
            crate::chosen::note(|| format!("shuffled {how:?}{}", scheme.as_ref().map(|s| format!(", by ranges of {:?}", s.columns)).unwrap_or_default()));
            if crate::env::is_set("PONDRA_DEBUG_SPREAD") {
                let over = job.exchanges.iter().map(|x| displayable(x.plan.as_ref()).one_line().to_string().trim().to_string()).collect::<Vec<_>>();
                eprintln!("spread: shuffled {how:?}{}: {over:?}", scheme.map(|s| format!(", by ranges of {:?}", s.columns)).unwrap_or_default());
            }
            // All steps at once, where the pieces can be taken while they are made (not from the store's objects), but
            // at the joins that may share out a hot partition, which wait for the sizes of the steps below them (`at_once`).
            if !lake.node.pieces_in_store && !lake.node.shuffles_stepped {
                slices.iter_mut().for_each(|s| s.shuffle.as_mut().expect("a shuffle").streamed = true);
                match run(lake, nodes, mine, &slices, job, scope).await {
                    Ok(out) => return Ok(Some(out)),
                    Err(e) if e.is::<Apart>() => return Err(e), // (planned the same way again, it would fail the same way)
                    Err(e) => {
                        // Given up whole (`run` let it go on every member), and run again one step after another,
                        // under an id of its own, so nothing of the first run's mixes with it; out of room too, as
                        // the stepped run holds less at once. (A member gone was stood in for inside the run, `at_once`:
                        // what reaches here is what that couldn't rescue.)
                        let room = out_of_room(&e);
                        crate::metrics::add(if room { &lake.node.metrics.streamed_out_of_room } else { &lake.node.metrics.streamed_failed }, 1);
                        eprintln!("shuffle: its steps at once failed ({e:#}); it runs again one step after another");
                        let again = uuid::Uuid::new_v4().to_string();
                        for s in slices.iter_mut() {
                            let sh = s.shuffle.as_mut().expect("a shuffle");
                            (s.id, sh.id, sh.streamed) = (again.clone(), again.clone(), false);
                        }
                        let Some(job) = Job::open(lake, &slices[mine], scope).await? else { bail!("shuffle: the stepped run's plan doesn't split") };
                        return run(lake, nodes, mine, &slices, job, scope).await.map(Some);
                    }
                }
            }
            return run(lake, nodes, mine, &slices, job, scope).await.map(Some); // (step 0 here uses this plan)
        }
    }
    Ok(None)
}

/// A shuffle's last step as its members answered it: each one's reply (its shape, and a write's files) and its parts.
type Last = Vec<(String, Vec<Spill>)>;

/// Every step of a shuffle on every node, then the coordinator's finish: a query's rows, or a write's files.
async fn run(lake: &Lake, nodes: &[String], mine: usize, slices: &[Slice], job: Arc<Job>, scope: &crate::rights::Scope) -> Result<Out> {
    let id = slices[mine].shuffle.as_ref().expect("a shuffle").id.clone();
    let streamed = slices[mine].shuffle.as_ref().is_some_and(|sh| sh.streamed);
    let write = slices[mine].shuffle.as_ref().and_then(|sh| sh.write.as_ref()).map(|w| w.table.clone());
    // (the last step's replies and parts: a query's finish runs over the parts, a write's files are in the replies)
    let end = async |last: Last| match &write {
        Some(table) => written(lake, last, table).map(|w| (Out::Written(w), None)),
        None => {
            let parts = match job.whole {
                true => last.into_iter().nth(mine).map(|(_, parts)| parts).unwrap_or_default(), // (every member's are the same)
                false => last.into_iter().flat_map(|(_, parts)| parts).collect(),
            };
            let (rows, finish) = timed("the finish", &nodes[mine], finished(&job.ctx, &job.plan, job.cut.as_ref(), parts)).await?;
            Ok((Out::Rows(rows), Some(finish)))
        }
    };
    let ends = Ends { lake, nodes, mine, id: &id, pieces: Some(job.pieces.clone()), also: Default::default() };
    let co = Coordinator { lake, nodes, mine, slices, job: &job, scope };
    let run = async {
        let (mut last, mut sizes): (Last, HashMap<usize, Vec<Vec<Vec<u64>>>>) = (vec![], HashMap::new());
        if streamed {
            let last = at_once(&co, &ends).await?;
            return end(last).await;
        }
        // Each member's part, where it runs: on the member, or once the member is gone, on a live one that stands in for
        // it (step 11.5: `Shuffle::hosts`), which every later step's takes from it are sent to.
        let in_store = slices[mine].shuffle.as_ref().is_some_and(|sh| sh.in_store);
        let (mut hosts, mut adapts): (Hosts, HashMap<usize, crate::skew::Adapt>) = (Hosts::default(), HashMap::new());
        let mut keyed: HashMap<usize, crate::join_filters::Sent> = HashMap::new(); // (merged build keys, by the probe side's exchange)
        for step in 0..=job.exchanges.len() {
            let adapt = adapted(lake, &job, step, &sizes, in_store, &keyed); // (what this step's joins make of their sides' sizes)
            adapts.insert(step, adapt.clone());
            let runs = (0..nodes.len()).map(|i| co.tried(i, step, &hosts, &adapt));
            let mut outs = futures::future::join_all(runs).await;
            if outs.iter().any(Result::is_err) {
                let failed: Vec<usize> = (0..nodes.len()).filter(|&i| outs[i].is_err()).collect();
                let room = outs.iter().any(|o| o.as_ref().err().is_some_and(out_of_room));
                let lost = co.lost(&hosts, &failed, room).await;
                let Some(lost) = lost else {
                    // (out of room, or nobody gone to stand in for: given up, as the step's first error says)
                    return Err(outs.into_iter().find_map(Result::err).expect("a failed step"));
                };
                gone_whole(&job, &lost)?;
                for &d in &lost {
                    co.stand_in(&mut hosts, &lost, d, &ends);
                }
                // A member's pieces went with it, so its part's steps before this one are run again on its stand-in, from
                // its slice of the tables and the live members' pieces for it, kept until the job ends. In the store
                // its pieces are still there, so only this step is.
                // (a stand-in that fails too gives the run up, and it runs again without the member gone: `shuffle`)
                let given_up = |e: anyhow::Error| anyhow::Error::from(Dead { node: lost[0], why: format!("stood in for, then {e:#}") });
                for before in (0..step).filter(|_| !in_store) {
                    let runs = lost.iter().map(|&d| co.rerun(d, before, &hosts, &adapts[&before], false, "gone"));
                    futures::future::try_join_all(runs).await.map_err(given_up)?;
                }
                // This step again: the parts gone on their stand-ins, the others that failed on their members, with fresh
                // operators (they were reading from a member gone: `received`'s second try).
                let runs = failed.iter().map(|&i| co.rerun(i, step, &hosts, &adapt, !lost.contains(&i), if lost.contains(&i) { "gone" } else { "read from one gone" }));
                for (i, out) in failed.iter().zip(futures::future::join_all(runs).await) {
                    outs[*i] = Ok(out.map_err(given_up)?);
                }
            }
            let outs = outs.into_iter().collect::<Result<Vec<_>>>()?;
            if step == job.exchanges.len() {
                last = outs.iter().map(|(reply, parts)| (reply.clone(), parts.clone())).collect();
            }
            // (an exchange's step also says how much each node sent to each node's partitions)
            let outs: Vec<(&str, &str, &str, Vec<Spill>)> = outs.iter().map(|(reply, parts)| {
                let (shape, sent, keys) = answered(reply);
                (shape, sent, keys, parts.clone())
            }).collect();
            if let Some((other, ..)) = outs.iter().find(|(shape, ..)| *shape != job.shape) {
                crate::metrics::add(&lake.node.metrics.fewer_planned, 1); // (members alike that planned it apart: `pondra_spread_fewer_total{reason="planned"}`)
                refused::<()>(format!("plans differ:\n  here:  {}\n  there: {other}", job.shape));
                bail!("nodes planned the query differently");
            }
            if step < job.exchanges.len() {
                sizes.insert(step, outs.iter().map(|(_, sent, ..)| cells_sent(sent)).collect::<Result<_>>()?);
            }
            // (a join's build side: every member's keys merged, for its probe side's step: `join_filters`)
            for f in job.filters.iter().filter(|f| f.build == step) {
                if let Some(merged) = merged_keys(&job, f, outs.iter().map(|(_, _, keys, _)| *keys))? {
                    keyed.insert(f.probe, merged);
                }
            }
        }
        end(last).await
    };
    let out = run.await;
    // (EXPLAIN ANALYZE: the finish, then what every part ran, steps in order, members in order, as each came)
    let mut ran_by = held(lake, |h| h.ran.remove(&id)).ok().flatten().unwrap_or_default();
    ran_by.order_by_key(|(step, member, ..)| (*step, *member));
    let out = out.and_then(|(out, finish)| match (out, finish) {
        (Out::Rows(_), Some(finish)) if slices[mine].analyze => explained(&finish, ran_by.into_iter().map(|(.., by, plan)| (by, plan)).collect()).map(Out::Rows),
        (out, _) => Ok(out),
    });
    crate::metrics::add(&lake.node.metrics.shuffled, (out.is_ok() && !job.exchanges.is_empty()) as u64);
    let ranged = slices[mine].shuffle.as_ref().is_some_and(|sh| sh.how == How::Ranged);
    crate::metrics::add(&lake.node.metrics.ranged, (out.is_ok() && ranged) as u64);
    ends.ended(out.is_ok()).await; // (all steps done or given up: nobody fetches from this node any more, from a stand-in's job either)
    out
}

/// The columns and files a write's members wrote (`write_last`), from their last step's replies (`exchange_step`): every
/// member's columns alike, as a split INSERT's (`insert`).
fn written(lake: &Lake, last: Last, table: &str) -> Result<crate::write::Written> {
    gathered(lake, table, last.iter().map(|(reply, _)| Ok(serde_json::from_str::<crate::write::Written>(answered(reply).1)?)).collect())
}

/// What step `step`'s joins make of what the steps below sent them (`skew::adapt`), counted: joins gone broadcast after
/// all (only with pieces on the members: `in_store`), and the others' hot partitions shared out.
fn adapted(lake: &Lake, job: &Job, step: usize, sizes: &HashMap<usize, Vec<Vec<Vec<u64>>>>, in_store: bool, keyed: &HashMap<usize, crate::join_filters::Sent>) -> crate::skew::Adapt {
    let mut adapt = crate::skew::adapt(&job.joins, step, sizes, !in_store);
    adapt.filters = keyed.get(&step).map(|keys| (step, keys.clone())).into_iter().collect(); // (a probe side's step: its join's merged build keys)
    crate::metrics::add(&lake.node.metrics.skew_splits, adapt.splits.len() as u64);
    crate::metrics::add(&lake.node.metrics.joins_broadcast, adapt.broadcasts.len() as u64);
    crate::metrics::add(&lake.node.metrics.join_filters, adapt.filters.len() as u64);
    adapt
}

/// A step's reply: the shape of the plan its member made, the bytes it sent each member's partitions, and the summary of
/// a build side's keys (`join_filters::Sent`, or null).
fn answered(reply: &str) -> (&str, &str, &str) {
    let mut lines = reply.splitn(4, '\n'); // (a fourth, what its part ran: `with_shown`)
    (lines.next().unwrap_or(""), lines.next().unwrap_or(""), lines.next().unwrap_or(""))
}

/// The bytes a reply says its step sent each member's partitions (`answered`). One that can't be read is an error, not a
/// step that sent nothing: the joins above are chosen by these sizes.
fn cells_sent(sent: &str) -> Result<Vec<Vec<u64>>> { serde_json::from_str(sent).with_context(|| format!("a member's answer doesn't say what it sent: {sent:?}")) }

/// Join `f`'s build keys, every member's (`keys`, as their replies carry them) merged into one: None where a member's
/// say nothing (none hashed is still a summary: an empty side's), so its probe side runs unfiltered.
fn merged_keys<'a>(job: &Job, f: &crate::join_filters::Join, keys: impl Iterator<Item = &'a str>) -> Result<Option<crate::join_filters::Sent>> {
    let Partitioning::Hash(exprs, _) = job.exchanges[f.build].plan.output_partitioning() else { return Ok(None) };
    let schema = job.exchanges[f.build].plan.schema();
    let types = exprs.iter().map(|e| e.data_type(&schema)).collect::<datafusion::error::Result<Vec<_>>>()?;
    let cap = job.ctx.state().config_options().optimizer.hash_join_inlist_pushdown_max_size;
    let mut merged: Option<crate::join_filters::Keys> = None;
    for k in keys {
        let Some(sent) = serde_json::from_str::<Option<crate::join_filters::Sent>>(k).ok().flatten() else { return Ok(None) };
        let Some(one) = crate::join_filters::Keys::from_sent(&sent, &types, cap)? else { return Ok(None) };
        match merged.as_mut() {
            Some(m) => m.merge(one)?,
            None => merged = Some(one),
        }
    }
    Ok(match merged {
        Some(mut m) => m.sent()?,
        None => None,
    })
}

/// A shuffle as its coordinator runs it: its members, each one's slice, its own job, and whose rights it reads with. What
/// never changes in a run is held here once, so that its steps, and the stand-ins that run them, need no more than their
/// member and the hosts.
struct Coordinator<'a> {
    lake: &'a Lake,
    nodes: &'a [String],
    mine: usize,
    slices: &'a [Slice],
    job: &'a Job,
    scope: &'a crate::rights::Scope,
}

impl Coordinator<'_> {
    /// Member `i`'s part of step `step`, as it runs now (`hosts`): its slice, told where every part is served (`Shuffle::hosts`),
    /// and with `share` (`Hosts::share_of`) the share of it that runs, over that share's own cut of the parts.
    fn part(&self, i: usize, step: usize, hosts: &Hosts, adapt: &crate::skew::Adapt, again: bool, share: Option<usize>) -> Slice {
        let mut s = self.slices[i].clone();
        let sh = s.shuffle.as_mut().expect("a shuffle");
        (sh.step, sh.splits, sh.broadcasts, sh.filters, sh.again) = (step, adapt.splits.clone(), adapt.broadcasts.clone(), adapt.filters.clone(), again);
        sh.hosts = hosts.clone();
        sh.share = share;
        if let (Some(j), Some(shared)) = (share, hosts.share_of(i, step)) {
            s.parts = shared.parts[j].clone();
        }
        s
    }

    /// One try of member `i`'s part of step `step` where it runs now (`hosts`), timed in the query's trace. Where the step is
    /// played in shares (`Hosts::share_of`), every share at once, each on its host, and their answers joined (`joined`).
    async fn once(&self, i: usize, step: usize, hosts: &Hosts, adapt: &crate::skew::Adapt, again: bool) -> Result<(String, Vec<Spill>)> {
        let Some(shared) = hosts.share_of(i, step) else {
            let s = self.part(i, step, hosts, adapt, again, None);
            return self.play(hosts.on(self.nodes, i), &s).await;
        };
        let runs = (0..shared.hosts.len()).map(|j| {
            let s = self.part(i, step, hosts, adapt, again, Some(j));
            async move { self.play(&shared.hosts[j], &s).await }
        });
        let answers = futures::future::try_join_all(runs).await?;
        joined(self.job, step, &answers)
    }

    /// The part `s` run on `host`: here, or a member's (`remote`). A stand-in's or a share's is marked as one, by the member it
    /// plays for (`Shuffle::stands_in`).
    async fn play(&self, host: &String, s: &Slice) -> Result<(String, Vec<Spill>)> {
        let (step, i) = s.shuffle.as_ref().map_or((0, 0), |sh| (sh.step, sh.me)); // (`i`: the member `s` is the part of)
        let role = s.shuffle.as_ref().filter(|sh| sh.stands_in()).map(|sh| sh.me);
        let began = crate::clock::Instant::now();
        let out = match *host == self.nodes[self.mine] {
            true => stage(self.lake, s, self.scope).await,
            false => remote(host, s, &self.lake.node).await,
        };
        crate::history::span_as(format!("step {step}"), host, role, began);
        // (EXPLAIN ANALYZE: what the part ran, kept for its run's answer, `explained`; a stand-in's and a second try's marked)
        if let Some(plan) = out.as_ref().ok().filter(|_| s.analyze).and_then(|(reply, _)| ran(reply)) {
            let by = s.shuffle.as_ref().filter(|sh| sh.stands_in()).map(|sh| self.stood_by(host, sh)).unwrap_or_default();
            let again = if s.shuffle.as_ref().is_some_and(|sh| sh.again) { ", again" } else { "" };
            let shown = (step, i, format!("step {step}, member {i}{again}{by}"), plan);
            let _ = held(self.lake, |h| h.ran.entry(s.id.clone()).or_default().push(shown));
        }
        out
    }

    /// Member `i`'s part of step `step`. A step is the same work every time (the buckets it reads are kept until the job
    /// ends), so a part that stumbles (a timeout, a restart mid-step) gets one more try before it is given up on (`Dead`).
    async fn tried(&self, i: usize, step: usize, hosts: &Hosts, adapt: &crate::skew::Adapt) -> Result<(String, Vec<Spill>)> {
        let first = match self.once(i, step, hosts, adapt, false).await {
            // Out of disk (SQLSTATE class 53) is the node's room, not its health: running the step again only fills the disk
            // again, so the query is given up here and runs on the coordinator.
            Err(first) if out_of_room(&first) => {
                eprintln!("shuffle: node {i}'s step {step} is out of room ({first:#}); it is not run again");
                return Err(first);
            }
            Err(first) => first,
            ok => return ok,
        };
        tokio::time::sleep(Duration::from_millis(250)).await;
        let began = crate::clock::Instant::now();
        match self.once(i, step, hosts, adapt, true).await {
            Ok(out) => {
                eprintln!("shuffle: node {i}'s step {step} failed ({first:#}); its second try answered");
                self.traced(hosts, i, step, &format!("{first:#}"), began);
                crate::metrics::add(&self.lake.node.metrics.steps_rerun_failed, 1);
                Ok(out)
            }
            Err(second) if out_of_room(&second) => Err(second),
            Err(second) => Err(Dead { node: i, why: format!("{first:#}; then {second:#}") }.into()),
        }
    }

    /// Member `i`'s part of step `step` run again, once, where it runs now (`hosts`): a part gone on its stand-in, whose job
    /// there is new; a live member's that failed with fresh operators (`again`). Written to the query's trace as it answers
    /// (`history::rerun`, `why`), and counted (`pondra_shuffle_steps_rerun_total`).
    async fn rerun(&self, i: usize, step: usize, hosts: &Hosts, adapt: &crate::skew::Adapt, again: bool, why: &str) -> Result<(String, Vec<Spill>)> {
        let began = crate::clock::Instant::now();
        let out = self.once(i, step, hosts, adapt, again).await;
        if out.is_ok() {
            self.traced(hosts, i, step, why, began);
            crate::metrics::add(if hosts.moved(self.nodes, i) { &self.lake.node.metrics.steps_rerun_lost } else { &self.lake.node.metrics.steps_rerun_failed }, 1);
        }
        out.with_context(|| format!("node {i}'s step {step}, run again on {}", hosts.on(self.nodes, i)))
    }

    /// The query's trace names each node that played member `i`'s step `step` again (`history::rerun`): every share's host where
    /// the step is played in shares, else the one host that plays the part (`hosts.on`). `began` is when the run began.
    fn traced(&self, hosts: &Hosts, i: usize, step: usize, why: &str, began: crate::clock::Instant) {
        match hosts.share_of(i, step) {
            Some(shared) => shared.hosts.iter().for_each(|host| crate::history::rerun(host, i, step, why, began)),
            None => crate::history::rerun(hosts.on(self.nodes, i), i, step, why, began),
        }
    }

    /// Of the parts whose step failed (`failed`), those whose members are gone: their hosts don't answer at all. None where
    /// the step can't go on with stand-ins: a part out of room (not run again), nobody gone (the step's own failure), this
    /// node gone (it can't be), a stand-in gone too, fewer than two members left (the query runs here: `shuffle`), or a member
    /// gone that holds shares of a lost member's steps: its shares went with it, and the run is given up, as after a stand-in's
    /// loss (a second loss, step 11a: the shares would have to be dealt a third time).
    async fn lost(&self, hosts: &Hosts, failed: &[usize], room: bool) -> Option<Vec<usize>> {
        if room {
            return None;
        }
        let probes = failed.iter().map(|&i| answers(self.lake, hosts.on(self.nodes, i), &self.nodes[self.mine]));
        let gone: Vec<usize> = failed.iter().zip(futures::future::join_all(probes).await).filter(|(_, up)| !up).map(|(&i, _)| i).collect();
        let live = hosts.live(self.nodes, &gone).count();
        let holding = gone.iter().any(|&d| hosts.holds_share(hosts.on(self.nodes, d)));
        (!gone.is_empty() && !gone.contains(&self.mine) && gone.iter().all(|&d| !hosts.moved(self.nodes, d)) && live >= 2 && !holding).then_some(gone)
    }

    /// Member `d` is gone (`gone`: and who with it): a live one stands in for it (`Hosts::stand_in`), and with the pieces on the
    /// members every live one plays a share of the steps that may be dealt again (`Job::shareable`): not in the store, where
    /// only the failed step runs again, and only where `dealt_again` can cut its parts.
    /// What each of them keeps of it is let go of at the run's end (`Ends::also`): a share's job whose last step never runs too.
    fn stand_in(&self, hosts: &mut Hosts, gone: &[usize], d: usize, ends: &Ends<'_>) {
        hosts.stand_in(self.nodes, gone, d);
        ends.also(d);
        let live: Vec<usize> = hosts.live(self.nodes, gone).collect();
        let in_store = self.slices[self.mine].shuffle.as_ref().is_some_and(|sh| sh.in_store);
        let steps = match in_store { true => vec![], false => self.job.shareable() }; // (two live or more: `lost` saw to it)
        let cut = match steps.is_empty() { true => None, false => dealt_again(&self.slices[d].parts, live.len()) };
        let names = |is: &[usize]| is.iter().map(|&i| self.nodes[i].as_str()).collect::<Vec<_>>().join(", ");
        match cut {
            Some(parts) => {
                hosts.shared.push(Shared { member: d, steps, hosts: live.iter().map(|&i| self.nodes[i].clone()).collect(), parts: Arc::new(parts) });
                live.iter().for_each(|&i| ends.also(i));
                eprintln!("shuffle: node {d} is gone; {} stands in for it, its scans shared by {}", hosts.on(self.nodes, d), names(&live));
            }
            None => eprintln!("shuffle: node {d} is gone; {} stands in for it", hosts.on(self.nodes, d)),
        }
    }

    /// How a stand-in's or a share's part is marked in EXPLAIN ANALYZE (`play`): the member `host` is, and for a share, its
    /// number among the shares of its step.
    fn stood_by(&self, host: &str, sh: &Shuffle) -> String {
        let Some(j) = self.nodes.iter().position(|n| n == host) else { return String::new() };
        match sh.share {
            Some(share) => {
                let of = sh.hosts.share_of(sh.me, sh.step).map_or(0, |s| s.hosts.len());
                format!(" (share {} of {of}, by member {j})", share + 1)
            }
            None => format!(" (stood in by member {j})"),
        }
    }
}

/// The answers of a step's shares as their member's one (`Coordinator::once`): what each sent every member's partitions added
/// up, and a build side's keys merged (`merged_keys`), so whoever reads a member's answer needs to know nothing of shares. A share
/// that planned the query apart is said so as a member's is: its shape is the answer's. A step played in shares is never the
/// last, so it gives no rows.
fn joined(job: &Job, step: usize, answers: &[(String, Vec<Spill>)]) -> Result<(String, Vec<Spill>)> {
    let shape = answers.iter().map(|(reply, _)| answered(reply).0).find(|shape| *shape != job.shape).unwrap_or_else(|| answers.first().map_or("", |(reply, _)| answered(reply).0));
    let mut sent: Vec<Vec<u64>> = vec![];
    for (reply, _) in answers {
        for (to, cells) in cells_sent(answered(reply).1)?.into_iter().enumerate() {
            if sent.len() <= to {
                sent.resize(to + 1, vec![]);
            }
            let row = &mut sent[to]; // (a share may have fewer partitions than another: a missing cell is 0)
            if row.len() < cells.len() {
                row.resize(cells.len(), 0);
            }
            for (q, bytes) in cells.into_iter().enumerate() {
                row[q] += bytes;
            }
        }
    }
    let keys = match job.filters.iter().find(|f| f.build == step) {
        Some(f) => merged_keys(job, f, answers.iter().map(|(reply, _)| answered(reply).2))?,
        None => None,
    };
    Ok((format!("{shape}\n{}\n{}", serde_json::to_string(&sent)?, serde_json::to_string(&keys)?), vec![]))
}

/// A member gone from a job with a volatile expression below an exchange gives its run up (`Dead`: the shuffle runs again
/// whole without it, or here) instead of being stood in for. A stand-in's steps run again would make those values anew
/// and send rows by them elsewhere than its first run did, while the live members keep what they took of the first:
/// rows counted twice or not at all (12-01 audit M5). Run whole again, every value is drawn once.
fn gone_whole(job: &Job, gone: &[usize]) -> Result<()> {
    match gone.first().filter(|_| job.volatile) {
        Some(&node) => Err(Dead { node, why: "gone; not stood in for, as a volatile expression below an exchange would draw its values again".into() }.into()),
        None => Ok(()),
    }
}

/// Whether node `host` answers at all (`/healthz`) within a few seconds: a member gone doesn't. This node (`me`) does.
async fn answers(lake: &Lake, host: &str, me: &str) -> bool { host == me || healthy(&lake.node, host).await }

/// Whether `host` answers `/healthz` within 5 s, asked by node `here`.
async fn healthy(here: &NodeState, host: &str) -> bool { healthy_within(here, host, Duration::from_secs(5)).await }

/// Whether `host` answers `/healthz` within `within`, asked by node `here`.
async fn healthy_within(here: &NodeState, host: &str, within: Duration) -> bool {
    let ask = get(here, host, "/healthz".to_string());
    tokio::time::timeout(within, ask).await.is_ok_and(|r| r.is_ok_and(|r| r.ok()))
}

/// How often `while_answers` asks a member's `/healthz`, each ask given as long.
const ASK_EVERY: Duration = Duration::from_millis(2500);

/// How long a member may answer no `/healthz` before its shuffle work is given up (`while_answers`): two leases (5 s), the
/// while its leader drops it from the cluster in.
const GONE_AFTER: Duration = Duration::from_secs(10);

/// A member that stopped answering while it ran what it was asked (`while_answers`): it may run on, once it is back.
#[derive(Debug)]
struct Quiet(String);

impl std::fmt::Display for Quiet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Quiet {}

/// `work` with member `host` (a step it runs, the pieces taken from it), given up once `host` stops answering at all: no
/// `/healthz` answer for `GONE_AFTER`, asked every `ASK_EVERY` while the work lasts. A member frozen (SIGSTOP, a long
/// pause, a network that drops without a reset) fails no call, so its shuffle waited as long as it was frozen (step 11.5d:
/// R2 on Google Cloud, 11-30, 20 s frozen, 20 s more for q9 and q18). Given up, the step fails, and its member is found
/// gone (`answers`) and stood in for (11.5a/b).
pub(crate) async fn while_answers<T>(here: &NodeState, host: &str, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    let stopped = async {
        let mut heard = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(ASK_EVERY).await;
            if healthy_within(here, host, ASK_EVERY).await {
                heard = tokio::time::Instant::now();
            } else if heard.elapsed() >= GONE_AFTER {
                return heard.elapsed();
            }
        }
    };
    tokio::select! {
        biased;
        out = work => out,
        quiet = stopped => Err(Quiet(format!("{host} stopped answering: no /healthz answer in {:.1} s", quiet.as_secs_f64())).into()),
    }
}

/// Every step of a streamed job on every member at once (piece 11.4b), each step's takes waiting for the pieces of the
/// step below, but at its adapt points (piece 11.4c): a step that joins two shuffled sides that may share out a hot
/// partition (`skew::joins`) starts once the steps below it have answered, so that their sizes say which partitions it
/// shares out, or whether it goes broadcast after all (`skew::adapt`), as the stepped run's do. The steps between two adapt points run at once. A member gone
/// is stood in for, and what failed runs again (piece 11.5b); any other failure fails the run, and `spread_once` runs it
/// again one step after another. The last step's replies and parts, in member order, as the stepped run gives them.
async fn at_once(co: &Coordinator<'_>, ends: &Ends<'_>) -> Result<Last> {
    let (lake, nodes, slices, job) = (co.lake, co.nodes, co.slices, co.job);
    let (n, in_store) = (job.exchanges.len(), slices[co.mine].shuffle.as_ref().is_some_and(|sh| sh.in_store));
    let (mut sizes, mut last): (HashMap<usize, Vec<Vec<Vec<u64>>>>, Last) = (HashMap::new(), vec![]);
    let (mut hosts, mut adapts): (Hosts, HashMap<usize, crate::skew::Adapt>) = (Hosts::default(), HashMap::new());
    let mut keyed: HashMap<usize, crate::join_filters::Sent> = HashMap::new(); // (a join's build keys, for its probe step in a later run of steps)
    let mut ran: Vec<usize> = vec![]; // (the steps of this run and the runs before it, in order)
    for steps in &job.runs {
        ran.extend(steps);
        ran.sort_unstable();
        for &step in steps {
            adapts.insert(step, adapted(lake, job, step, &sizes, in_store, &keyed));
        }
        // (in step, then member, order: what each member sent to each member's partitions, by step, as the stepped run keeps it)
        let cells: Vec<(usize, usize)> = steps.iter().flat_map(|&step| (0..nodes.len()).map(move |i| (step, i))).collect();
        let runs = cells.iter().map(|&(step, i)| co.once(i, step, &hosts, &adapts[&step], false));
        let mut outs = built(co, &hosts, &cells, steps, runs).await;
        if outs.iter().filter_map(|o| o.as_ref().err()).any(apart) {
            // (a member that planned it apart said so: it isn't run again one step after another, which plans it the same way)
            crate::metrics::add(&lake.node.metrics.fewer_planned, 1);
            refused::<()>(format!("plans differ: {:#}", outs.iter().find_map(|o| o.as_ref().err().filter(|e| apart(e))).expect("an apart")));
            return Err(Apart.into());
        }
        if outs.iter().any(Result::is_err) {
            // A member gone (step 11.5b): a live one stands in for it, as in the stepped run, and what failed runs again,
            // here one step after another (each step's takes then find the step below them put, not its first try's
            // failure). What can't be rescued gives the run up whole, and it runs again stepped (`spread_once`).
            let failed: Vec<(usize, usize)> = cells.iter().zip(&outs).filter(|(_, o)| o.is_err()).map(|(c, _)| *c).collect();
            let mut parts: Vec<usize> = failed.iter().map(|&(_, i)| i).collect();
            (parts.sort_unstable(), parts.dedup());
            let room = outs.iter().any(|o| o.as_ref().err().is_some_and(out_of_room));
            let Some(gone) = co.lost(&hosts, &parts, room).await else {
                return Err(outs.into_iter().find_map(Result::err).expect("a failed step"));
            };
            gone_whole(job, &gone)?;
            for &d in &gone {
                co.stand_in(&mut hosts, &gone, d, ends);
            }
            let given_up = |e: anyhow::Error| anyhow::Error::from(Dead { node: gone[0], why: format!("stood in for, then {e:#}") });
            // What runs again: every step that failed; and with pieces on the members, every step of a part gone up to
            // this run's end, earlier runs' too (its pieces went with it), but a last step it answered.
            let answered = |c: (usize, usize)| cells.iter().zip(&outs).any(|(&at, o)| at == c && o.is_ok());
            let mut again = failed.clone();
            for &d in gone.iter().filter(|_| !in_store) {
                again.extend(ran.iter().filter(|&&step| step < n || !answered((n, d))).map(|&step| (step, d)));
            }
            (again.sort_unstable(), again.dedup());
            for &step in &ran {
                let wave: Vec<usize> = again.iter().filter(|&&(at, _)| at == step).map(|&(_, i)| i).collect();
                let why = |i: usize| if gone.contains(&i) { "gone" } else { "read from one gone" };
                let runs = wave.iter().map(|&i| co.rerun(i, step, &hosts, &adapts[&step], !gone.contains(&i), why(i)));
                for (i, out) in wave.iter().zip(futures::future::join_all(runs).await) {
                    let out = out.map_err(given_up)?;
                    if let Some(at) = cells.iter().position(|&c| c == (step, *i)).filter(|&at| outs[at].is_err()) {
                        outs[at] = Ok(out); // (a step of an earlier run, or one that had answered, keeps what it answered)
                    }
                }
            }
        }
        // (a join's build keys for its probe step in a later run of steps: given with that step, as the stepped run gives them)
        for f in job.filters.iter().filter(|f| steps.contains(&f.build) && !ran.contains(&f.probe)) {
            let keys: Option<Vec<&str>> = cells.iter().zip(&outs).filter(|((step, _), _)| *step == f.build).map(|(_, o)| o.as_ref().ok().map(|(reply, _)| answered(reply).2)).collect();
            if let Some(merged) = keys.map(|keys| merged_keys(job, f, keys.into_iter())).transpose()?.flatten() {
                keyed.insert(f.probe, merged);
            }
        }
        for (&(step, _), out) in cells.iter().zip(outs) {
            let (reply, parts) = out?;
            let (shape, sent, _) = answered(&reply);
            if shape != job.shape {
                crate::metrics::add(&lake.node.metrics.fewer_planned, 1);
                refused::<()>(format!("plans differ:\n  here:  {}\n  there: {shape}", job.shape));
                return Err(Apart.into());
            }
            match step == n {
                true => last.push((reply.clone(), parts)),
                false => sizes.entry(step).or_default().push(cells_sent(sent)?),
            }
        }
    }
    Ok(last)
}

/// A run of steps' cells (`cells`, each a step and a member), all at once (`runs`), answered in cell order. As the last
/// member's part of a join's build step answers, the members' keys merged are told to every member running the join's
/// probe step in the same run (`tell`, step 11.8b): its scans prune what they have not read yet by them, and its rows not
/// yet sent are dropped. A probe step that waits for them (`waits`) is told too where there are none (a member said
/// nothing, or a build part failed), and then reads unfiltered.
async fn built<F: std::future::Future<Output = Result<(String, Vec<Spill>)>>>(co: &Coordinator<'_>, hosts: &Hosts, cells: &[(usize, usize)], steps: &[usize], runs: impl Iterator<Item = F>) -> Vec<Result<(String, Vec<Spill>)>> {
    use futures::StreamExt;
    let (lake, job) = (co.lake, co.job);
    let mut outs: Vec<Option<Result<(String, Vec<Spill>)>>> = (0..cells.len()).map(|_| None).collect();
    let mut running: futures::stream::FuturesUnordered<_> = runs.enumerate().map(|(at, run)| async move { (at, run.await) }).collect();
    let mut telling = futures::stream::FuturesUnordered::new();
    let mut open: Vec<&crate::join_filters::Join> = job.filters.iter().filter(|f| steps.contains(&f.build) && steps.contains(&f.probe)).collect();
    // (until every part has answered: a tell still on its way then is dropped, as its probe step has run, and a member
    // that froze after its build must not hold the run up, its stand-in unstarted: 12-01 audit M4)
    while !running.is_empty() {
        tokio::select! {
            Some((at, out)) = running.next() => {
                outs[at] = Some(out);
                open.retain(|f| {
                    let mut built = cells.iter().zip(&outs).filter(|((step, _), _)| *step == f.build).map(|(_, o)| o.as_ref().map(|o| o.as_ref().ok().map(|(reply, _)| answered(reply).2)));
                    if built.clone().any(|o| o.is_none()) {
                        return true; // (a member's part still running)
                    }
                    let keys = built.by_ref().map(Option::flatten).collect::<Option<Vec<&str>>>(); // (None: one failed)
                    let merged = keys.and_then(|keys| merged_keys(job, f, keys.into_iter()).ok().flatten());
                    if merged.is_some() {
                        crate::metrics::add(&lake.node.metrics.join_filters, 1);
                    }
                    let probe = f.probe;
                    telling.push(async move { tell(co, hosts, probe, merged.as_ref()).await });
                    false
                });
            }
            Some(()) = telling.next() => {}
            else => break,
        }
    }
    outs.into_iter().map(|o| o.expect("every cell answered")).collect()
}

/// The joins of `region` whose build keys filter their probe side's scans on every node (`join_filters`): both sides
/// shuffled by key, or the build side a table every node reads whole and keeps its own keys of (`Exchange::own`), whose
/// keys every node then hashes all of. TPC-DS q10's customers of a few counties, read whole, filtered nothing: every
/// node shuffled its 380 thousand store sales of four months to meet 4,700 of them (12-06, SF10 on 3 nodes: 4.1 MB
/// sent, 0.7 MB filtered by their keys).
fn filters(region: &Arc<dyn ExecutionPlan>, exchanges: &[Exchange]) -> Vec<crate::join_filters::Join> {
    let keyed = |p: &Arc<dyn ExecutionPlan>| exchanges.iter().position(|x| Arc::ptr_eq(&x.plan, p)).map(|k| (k, hashed(p)));
    let own = |k: usize| exchanges[k].own;
    crate::join_filters::joins(region, &keyed, &own)
        .into_iter()
        // (an own build's keys only where its probe would wait for them, `worth_waiting`: a whole table's keys, as TPC-DS
        // q05's stores, pass every probe row, and filtering by them as they came made it 6% slower: 12-06, GCP, 3 nodes)
        .filter(|j| !own(j.build) || worth_waiting(&exchanges[j.build].plan, &exchanges[j.probe].plan))
        .collect()
}

/// A streamed job's steps `0..=n` in runs (`at_once`), each run at once once the runs before it have answered. A join's
/// step (`skew::adapt`) runs after the run that answered its sides' steps; a join's probe side runs no earlier than its
/// build side, which tells it its keys (`waits`, `built`); any other step runs with the latest of the steps it reads
/// (`step_reads`: step `k` reads `reads[k]`). Steps that read nothing of each other run side by side: TPC-DS q64's two
/// `cross_sales`, each a chain of joins over a few hundred rows, ran one after the other, a join's step cutting both
/// (12-05, SF10 on 3 nodes: 3.0 s spread, 2.3 s on one node).
fn segments(reads: &[Vec<usize>], joins: &[crate::skew::Join], filters: &[crate::join_filters::Join]) -> Vec<Vec<usize>> {
    let mut run = vec![0usize; reads.len()];
    loop {
        // (each step no earlier than its constraints say, till none moves: they only ever push a step later, and a
        // step's constraints name steps it reads, or its join's other side, never one that reads it)
        let mut moved = false;
        for k in 0..reads.len() {
            let mut at = reads[k].iter().map(|&d| run[d]).max().unwrap_or(0);
            for j in joins.iter().filter(|j| j.step == k && k > 0) {
                at = at.max(j.sides.iter().filter(|&&d| d < reads.len()).map(|&d| run[d] + 1).max().unwrap_or(0));
            }
            for f in filters.iter().filter(|f| f.probe == k && f.build < reads.len()) {
                at = at.max(run[f.build]);
            }
            if at > run[k] {
                (run[k], moved) = (at, true);
            }
        }
        if !moved {
            break;
        }
    }
    let mut runs: std::collections::BTreeMap<usize, Vec<usize>> = Default::default();
    for (k, r) in run.into_iter().enumerate() {
        runs.entry(r).or_default().push(k);
    }
    runs.into_values().collect()
}

/// What each of a job's steps `0..=n` reads (`segments`): the exchanges in its plan, not looked into; the last step
/// every one (it gathers what they made); and a step after the subqueries' steps those too (it may read their answers).
fn step_reads(exchanges: &[Exchange], subqueries: &[Subquery]) -> Vec<Vec<usize>> {
    fn within(p: &Arc<dyn ExecutionPlan>, exchanges: &[Exchange], out: &mut Vec<usize>) {
        for c in p.children() {
            match exchanges.iter().position(|x| Arc::ptr_eq(&x.plan, c)) {
                Some(k) => out.push(k),
                None => within(c, exchanges, out),
            }
        }
    }
    let (n, answered) = (exchanges.len(), subqueries.last().map_or(0, |q| q.from));
    (0..=n)
        .map(|k| {
            let mut read = vec![];
            match exchanges.get(k) {
                Some(x) => within(&x.plan, exchanges, &mut read),
                None => read.extend(0..n),
            }
            if k >= answered {
                read.extend(0..answered);
            }
            (read.sort_unstable(), read.dedup());
            read.retain(|&d| d != k);
            read
        })
        .collect()
}

/// A step that ran out of disk or memory (SQLSTATE class 53): the query is not shuffled again.
fn out_of_room(e: &anyhow::Error) -> bool {
    crate::codes::of(e).starts_with("53")
}

/// Members of one release that planned a streamed shuffle apart (`at_once`): it isn't run again one step after another,
/// which plans it the same way.
#[derive(Debug)]
struct Apart;

impl std::fmt::Display for Apart {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("nodes planned the query differently") }
}

impl std::error::Error for Apart {}

/// Whether a step's error, here or a member's, says the members planned the query apart (`pieces::take`, `step`, `finished`).
fn apart(e: &anyhow::Error) -> bool {
    let said = format!("{e:#}");
    said.contains("planned the query apart") || said.contains("planned the query differently")
}

/// A node that failed its step twice: the shuffle runs again without it.
#[derive(Debug)]
struct Dead {
    node: usize,
    why: String,
}

impl std::fmt::Display for Dead {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "node {} dropped out of the shuffle: {}", self.node, self.why) }
}

impl std::error::Error for Dead {}

/// A shuffle on one node: its plan, and the buckets it keeps for the others.
struct Job {
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    exchanges: Vec<Exchange>, // the exchanges below the cut, bottom-up
    cut: Option<Arc<dyn ExecutionPlan>>,     // the first gather on the plan's path down (None: nodes run it all)
    // Below the cut every node ends with the same rows, sent all of them by an exchange (`everywhere`, `sorted_everywhere`):
    // the coordinator finishes its own alone.
    whole: bool,
    shape: String,
    id: String,
    // What may answer otherwise below an exchange (`random()`, `uuid()`, a sequence's `nextval`, a volatile user function:
    // `reuse::answers_otherwise`): a member gone isn't stood in for (`gone_whole`).
    volatile: bool,
    buckets: Arc<Kept>, // (exchange, node) -> its rows for that node, by partition (`pieces::Members`)
    steps: tokio::sync::watch::Sender<Steps>, // which of its exchanges' steps put their pieces here, or failed: what a streamed take waits on
    pieces: Arc<dyn pieces::Pieces>, // where its pieces wait between steps, as its coordinator chose
    subqueries: Vec<Subquery>, // answered as soon as the exchanges they need are done
    joins: Vec<crate::skew::Join>, // shuffled joins that may share out a hot partition
    filters: Vec<crate::join_filters::Join>, // shuffled joins whose build keys may filter their probe side's scans…
    runs: Vec<Vec<usize>>, // its steps in the runs a streamed job runs them in (`segments`)
    probes: HashMap<usize, Arc<datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr>>, // …each one's filter here, by its probe's exchange
    touched: Mutex<crate::clock::Instant>, // when a step of it last ran here, or a member last took a piece (`stale`)
    done: std::sync::atomic::AtomicBool, // its last step ran here (others may still fetch)
    node: Arc<NodeState>, // its lake's node: its folder (`spill::dir`), and the counters of what its steps spill, take in and wait for
    // The exchanges a copy held for its uses reads (`holds`), which every step that uses the copy reads, and what each
    // brought this node, by try: one take serves them all (a second would fetch the same pieces into the same files).
    shared: std::collections::HashSet<usize>,
    taken: Mutex<HashMap<(usize, String), Arc<dyn ExecutionPlan>>>,
}

/// A job's kept buckets (`Job::buckets`): each step's output here, by exchange and member, a `Spill` per partition, kept
/// until the job ends for a step run again or a stand-in (11.5). They are a cache on the node's line (`shuffle`, step
/// 11.6), which gives back before the others (`Ledger::charge_first`): it is read again only by a rerun or a stand-in, from
/// this node's disk. Giving back writes their rows held in memory to that disk, biggest first, never drops them; a bucket
/// read now (`Spill::put_down`) and a disk that refuses (53100) keep theirs.
#[derive(Default)]
pub(crate) struct Kept {
    buckets: Mutex<HashMap<(usize, usize), Vec<Spill>>>,
    metrics: Arc<crate::metrics::Metrics>, // (its node's: `kept_written`)
}

impl std::ops::Deref for Kept {
    type Target = Mutex<HashMap<(usize, usize), Vec<Spill>>>;
    fn deref(&self) -> &Self::Target { &self.buckets }
}

impl crate::ledger::Charged for Kept {
    fn held(&self) -> usize {
        let buckets = self.buckets.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut seen = std::collections::HashSet::new();
        buckets.values().flatten().filter(|s| s.rows_id().is_some_and(|id| seen.insert(id))).map(Spill::in_memory).sum() // (a bucket's copies, once)
    }

    fn give_back(&self, bytes: usize) -> usize {
        let mut buckets = match self.buckets.try_lock() {
            Ok(b) => b,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return 0, // (a step putting, or a take copying: asked again at the next look)
        };
        // (each bucket with its copies, the biggest first: a whole exchange's is written once for all of them)
        let mut kept: HashMap<usize, Vec<&mut Spill>> = HashMap::new();
        for s in buckets.values_mut().flatten() {
            if let Some(id) = s.rows_id() {
                kept.entry(id).or_default().push(s);
            }
        }
        let mut kept: Vec<Vec<&mut Spill>> = kept.into_values().collect();
        kept.order_by_key(|copies| std::cmp::Reverse(copies[0].in_memory()));
        let mut freed = 0;
        for mut copies in kept {
            if freed >= bytes {
                break;
            }
            let (first, others) = copies.split_first_mut().expect("a bucket, then its copies");
            match first.put_down(others) {
                Ok(n) => freed += n,
                Err(_) => break, // (the disk refuses: the rest stay in memory)
            }
        }
        crate::metrics::add(&self.metrics.kept_written, freed as u64);
        freed
    }

    fn gives_back(&self) -> bool { true }
}

/// Which of a job's exchange steps have put their pieces on this member (`Pieces::put`), or failed here, and whether
/// the job was given up on here (`forget`): what a streamed take of a step not yet put waits on (`pieces::kept_when`).
#[derive(Default)]
pub(crate) struct Steps {
    pub(crate) put: HashMap<usize, std::result::Result<(), (&'static str, String)>>, // (an error's SQLSTATE and words: every take waiting gets it)
    pub(crate) forgotten: bool,
}

/// A scalar subquery a shuffle answers on the way (`hoist`): its plan, where its answer goes, and
/// the step from which it can be worked out (its own exchanges done).
struct Subquery {
    plan: Arc<dyn ExecutionPlan>,
    index: SubqueryIndex,
    results: ScalarSubqueryResults,
    from: usize,
    answered: tokio::sync::OnceCell<()>, // (a streamed job's steps run at once, and the first of them that may answers it, once)
}

/// The shuffles a node takes part in, kept on its lake (`lake_state.rs`): each one's job here, by its id, and the ones
/// given up on in the last ten minutes, which a step still on its way here must not open again (`forget`).
pub struct Shuffles {
    held: Mutex<Held>,
    changed: tokio::sync::watch::Sender<u64>, // bumped as a job opens here or is forgotten: what a take waiting for one wakes on (`opened`)
}

#[derive(Default)]
struct Held {
    jobs: HashMap<String, Arc<Job>>,
    dropped: HashMap<String, crate::clock::Instant>,
    opening: HashMap<String, Arc<tokio::sync::Mutex<()>>>, // a streamed job's, held while one of its steps opens it, so its others find it open (`step`)
    ran: HashMap<String, Vec<Ran>>, // a spread EXPLAIN ANALYZE's: what each part ran, until its run takes them (`explained`)
}

impl crate::lake_state::LakeState for Shuffles {
    const NAME: &'static str = "spmd";
    const ABOUT: &'static str = "the shuffles its node takes part in, those given up on in the last ten minutes, and what a spread EXPLAIN ANALYZE's parts ran until it answers";
    fn make() -> Self {
        Shuffles { held: Default::default(), changed: tokio::sync::watch::Sender::new(0) }
    }
}

/// Lake `lake`'s shuffles, held while they are looked at or changed.
fn held<T>(lake: &Lake, f: impl FnOnce(&mut Held) -> T) -> Result<T> {
    let shuffles = lake.state::<Shuffles>()?;
    let mut held = shuffles.held.lock().unwrap();
    Ok(f(&mut held))
}

/// The keys of the jobs open on this lake's node (a share's job is `id~i.j`): what a run leaves behind, for the sim's tests.
#[cfg(test)]
pub(crate) fn jobs_here(lake: &Lake) -> Vec<String> {
    held(lake, |held| held.jobs.keys().cloned().collect()).unwrap_or_default()
}

/// A job opened here, or was forgotten: a take waiting for one looks again (`opened`).
fn changed(lake: &Lake) {
    if let Ok(shuffles) = lake.state::<Shuffles>() {
        shuffles.changed.send_modify(|n| *n += 1);
    }
}

/// Job `id` here once it has opened, waited for while its steps are still on their way (a streamed job's take can
/// reach a sender before any step of it has): Err once the job is given up on here (`forget`). Its caller bounds the
/// wait (`WAITED`).
async fn opened(lake: &Lake, id: &str) -> Result<Arc<Job>> {
    let mut changed = lake.state::<Shuffles>()?.changed.subscribe();
    loop {
        changed.borrow_and_update();
        match held(lake, |held| (held.jobs.get(id).cloned(), held.dropped.contains_key(shuffle_of(id))))? {
            (Some(job), _) => return Ok(job),
            (None, true) => bail!("shuffle abandoned"),
            (None, false) => changed.changed().await?,
        }
    }
}

/// How long a streamed take waits for its sender's step (`bucket`, `pieces::later`): past it, the steps run one after another.
pub(crate) const WAITED: Duration = Duration::from_secs(600);

/// The lock a streamed job's steps open it under, one per job: the first of them to reach this node opens it, and the
/// others, waiting, then find it open (`step`).
fn opening(lake: &Lake, id: &str) -> Result<Arc<tokio::sync::Mutex<()>>> {
    held(lake, |held| held.opening.entry(id.to_string()).or_default().clone())
}

impl Drop for Job {
    /// What the job spilled goes with it (the coordinator clears its own as soon as the last step
    /// is in; the others' go when their job is forgotten, a minute later).
    fn drop(&mut self) {
        crate::spill::clear(&self.id, &self.node);
        self.probes.values().for_each(|f| f.mark_complete()); // (none waits on one past its job: `join_filters`)
    }
}

/// Forget one shuffle here and delete what it spilled (`GET /cluster/shuffle?drop=true`: the
/// coordinator gave up on it, so nobody will fetch from it again). It is remembered as dropped for
/// a while: a step of it still on its way here must not open it again and leave its buckets behind.
pub fn forget(lake: &Lake, id: &str) {
    let keys = held(lake, |held| {
        // (marked and taken out at once: `Job::open` checks under the same hold)
        held.dropped.retain(|_, at| at.elapsed().as_secs() < 600);
        held.dropped.insert(id.to_string(), crate::clock::Instant::now());
        held.opening.retain(|key, _| shuffle_of(key) != id);
        held.ran.remove(id); // (a part that answered after its run gave up)
        // (its own job here, and any a stand-in for a member gone opened: `Shuffle::key`)
        let keys: Vec<String> = held.jobs.keys().filter(|key| shuffle_of(key) == id).cloned().collect();
        for key in &keys {
            if let Some(job) = held.jobs.remove(key) {
                job.steps.send_modify(|s| s.forgotten = true); // (a take waiting for one of its steps ends: `pieces::kept_when`)
            }
        }
        keys
    })
    .unwrap_or_default();
    changed(lake);
    crate::spill::clear(id, &lake.node);
    keys.iter().filter(|key| *key != id).for_each(|key| crate::spill::clear(key, &lake.node));
}

/// Forget lake `lake`'s finished shuffles (and delete what they spilled). Runs every half minute on every node, so a
/// node that took part in a shuffle frees its scratch without being asked.
pub fn gc(lake: &Lake) {
    let _ = held(lake, |held| {
        held.jobs.retain(|_, j| !Job::stale(j));
        held.opening.retain(|_, lock| Arc::strong_count(lock) > 1); // (an open that was dropped midway left its lock)
    });
}

/// Is a kept job that `held` hold, `done` or not, and left alone for `left`, let go (`Job::stale`)?
fn left_alone(held: usize, left: Duration, done: bool) -> bool { held == 1 && left >= Duration::from_secs(if done { 30 } else { 3600 }) }

impl Job {
    /// Plan the slice's query; None if it can't be split into shuffle stages.
    async fn open(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<Option<Arc<Job>>> {
        let (ctx, plan) = plan(lake, s, scope).await?;
        let (plan, hoisted) = hoist(plan)?;
        let plan = sorted_everywhere(by_key(plan, ctx.state().config().target_partitions())?)?;
        // (each copy held for its uses one plan wherever it is used, so the exchanges in it run once: `holds`)
        let alike = crate::reuse::alike(std::iter::once(plan).chain(hoisted.iter().map(|h| h.0.clone())).collect())?;
        let (mut plans, done) = (vec![], Default::default());
        for p in alike {
            plans.push(whole_keys(&ctx, p, &done).await?);
        }
        let mut plans = plans.into_iter();
        let plan = plans.next().context("a plan")?;
        let hoisted: Vec<Hoisted> = hoisted.into_iter().zip(plans).map(|((_, index, results), plan)| (plan, index, results)).collect();
        // The subqueries first: their exchanges are the job's first steps, and every step after
        // them can use their answers.
        let (mut exchanges, mut subqueries) = (vec![], vec![]);
        for (plan, index, results) in hoisted {
            if spread(&plan, &mut exchanges) != Some(Spread::Whole) {
                return Ok(refused("a subquery that can't be answered alike on every node"));
            }
            subqueries.push(Subquery { plan, index, results, from: exchanges.len(), answered: Default::default() });
        }
        let mut cut = None;
        let mut p = plan.clone();
        while let [child] = p.children()[..] {
            if gathers(&p) {
                cut = Some(p.clone());
                break;
            }
            if hashed(&p) {
                break;
            }
            p = child.clone();
        }
        let region = cut.as_ref().map_or(plan.clone(), |c| c.children()[0].clone());
        // What reaches the coordinator is split between the nodes, or the same on every node once an exchange sent them
        // all of it (a whole copy from each would count everything once per node: the coordinator finishes its own).
        let before = exchanges.len();
        let whole = match spread(&region, &mut exchanges) {
            Some(Spread::Split | Spread::Keyed | Spread::Ranged) => false, // (no exchanges is fine: every node runs its share, the coordinator merges)
            Some(Spread::Whole) if exchanges.len() > before => true,
            _ => return Ok(None),
        };
        let (id, key, in_store) = s.shuffle.as_ref().map(|sh| (sh.id.clone(), sh.key(), sh.in_store)).expect("a shuffle");
        let relied = relied(&region, &exchanges);
        let which = |p: &Arc<dyn ExecutionPlan>| exchanges.iter().position(|x| Arc::ptr_eq(&x.plan, p)).map(|k| (k, hashed(p) && !exchanges[k].own && !relied.contains(&k)));
        let joins = crate::skew::joins(&region, &which, exchanges.len());
        let filters = filters(&region, &exchanges);
        let runs = segments(&step_reads(&exchanges, &subqueries), &joins, &filters);
        // (each probe side's scans get its join's filter as `true`, made the merged one once the build side is in)
        let probes = filters.iter().filter_map(|f| match exchanges[f.probe].plan.output_partitioning() {
            Partitioning::Hash(keys, _) => Some((f.probe, Arc::new(datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr::new(keys.clone(), datafusion::physical_expr::expressions::lit(true))))),
            _ => None,
        }).collect();
        let shape = shape(&region);
        let mut reads: HashMap<usize, usize> = HashMap::new(); // (how many places in the plan read each exchange)
        for p in std::iter::once(&plan).chain(subqueries.iter().map(|q| &q.plan)) {
            crate::optimize::execs_seen(p, &mut |n| {
                if let Some(k) = exchanges.iter().position(|x| Arc::ptr_eq(&x.plan, n)) {
                    *reads.entry(k).or_default() += 1;
                }
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            })?;
        }
        let shared = reads.into_iter().filter(|(_, n)| *n > 1).map(|(k, _)| k).collect();
        held(lake, |held| {
            // (a shuffle given up on while this one was being planned must not be left behind)
            ensure!(!held.dropped.contains_key(&id), "shuffle abandoned");
            held.jobs.retain(|_, j| !Job::stale(j));
            // (a retry's open, beside the first try's still planning, takes the job the first try made: one job holds
            // the shuffle's buckets, and only its drop clears them, so no second one is made to be dropped)
            if let Some(open) = held.jobs.get(&key) {
                return Ok(Some(open.clone()));
            }
            let buckets = Arc::new(Kept { buckets: Default::default(), metrics: lake.node.metrics.clone() });
            if let Some(line) = lake.node.line.get() {
                line.charge_first("shuffle", Arc::downgrade(&buckets) as std::sync::Weak<dyn crate::ledger::Charged>); // (it goes with the job)
            }
            let volatile = exchanges.iter().any(|x| crate::reuse::answers_otherwise(&x.plan).unwrap_or(true));
            let job = Arc::new(Job { id: key.clone(), ctx, plan, exchanges, cut, whole, shape, volatile, buckets, steps: tokio::sync::watch::Sender::new(Steps::default()), pieces: pieces::of(lake, in_store), subqueries, joins, filters, runs, probes, touched: Mutex::new(crate::clock::Instant::now()), done: Default::default(), node: lake.node.clone(), shared, taken: Default::default() });
            held.jobs.insert(key, job.clone());
            Ok(Some(job))
        })
        .inspect(|_| changed(lake))?
    }

    /// Does running it across `n` nodes pay (`guard.rs`), for a query reading `read` bytes? What
    /// its exchanges move — a hash exchange's rows but the share each node keeps, an all-gather's
    /// to every other node, a whole table's own keys nothing — and what reaches the coordinator.
    /// Where its members write its last step's rows (`writes`: `shuffled_insert`), none reach it,
    /// and the writing is shared out as the reading is: here it costs at least as long as reading
    /// as many bytes, so they count with what it reads (a view's first fill of 1 GB on 3 nodes:
    /// 0.55 GB counted as gathered and its 0.8 GB written left out kept it on one node).
    fn pays(&self, lake: &Lake, sql: &str, link: crate::guard::Link, read: u64, n: usize, writes: bool) -> bool {
        let (n, out) = (n as u64, |p: &Arc<dyn ExecutionPlan>| crate::guard::bytes_out(p).unwrap_or(3 * read));
        let moved: u64 = self.exchanges.iter().map(|x| match (x.own, x.whole) {
            (true, _) => 0,
            (_, true) => out(&x.plan) * (n - 1),
            _ => out(&x.plan) * (n - 1) / n,
        }).sum();
        let last = out(&self.cut.as_ref().map_or(self.plan.clone(), |c| c.children()[0].clone()));
        let (gathered, written) = match writes {
            true => (0, last),
            false => (last * (n - 1) / n, 0),
        };
        crate::guard::pays(lake, sql, link, moved + gathered, self.exchanges.len(), read + written, n as usize)
    }

    /// Do steps `a` and `b` run at once, in a streamed job (`runs`)? Else the first of them has answered on every member
    /// before the other starts.
    fn at_once(&self, a: usize, b: usize) -> bool { self.runs.iter().any(|run| run.contains(&a) && run.contains(&b)) }

    /// A step of it ran here now, or a member took a piece.
    fn touch(&self) { *self.touched.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = crate::clock::Instant::now(); }

    /// Done here and left alone for half a minute (the others have fetched what they need), or for an hour with no step run
    /// and no piece taken, as another member's one step may take: its coordinator is gone, which says when it gives a job up
    /// (`forget`). Never one that something here still works with, which holds `job` too. (Ten minutes from its opening, a
    /// longer shuffle lost the pieces of the steps behind it, on every member at once.)
    fn stale(job: &Arc<Job>) -> bool {
        let left = job.touched.lock().unwrap_or_else(std::sync::PoisonError::into_inner).elapsed();
        left_alone(Arc::strong_count(job), left, job.done.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// What step `step` runs on each member, over what the steps below it sent: below its exchange (or the exchange's own plan,
    /// where every member has it whole), or after the last one, below the cut.
    fn top(&self, step: usize) -> Arc<dyn ExecutionPlan> {
        if step == self.exchanges.len() {
            return self.cut.as_ref().map_or(self.plan.clone(), |c| c.children()[0].clone());
        }
        let x = &self.exchanges[step];
        match x.whole {
            true => x.plan.clone(),
            false => x.plan.children()[0].clone(),
        }
    }

    /// The steps of a lost member's part that may be dealt again, a share to each live member (`dealt_again`, step 11a): those
    /// that read tables and no exchange (one between two scalar subqueries may read the first's answer, which its share works
    /// out for itself from the pieces sent to the lost member), their rows split among the members. None where a member could
    /// tell the two dealings apart: the live ones keep what they took of the first, so a step that breaks a tie by the order of
    /// its rows (`by_rows`) would keep one row here and another there. The last step is worked out once for each row, so only
    /// what every member has whole there must come out the same (`same_everywhere`). Worked out when a member is lost: a run that
    /// loses none pays nothing for it.
    fn shareable(&self) -> Vec<usize> {
        let n = self.exchanges.len();
        let same = self.exchanges.iter().all(|x| by_rows(&x.plan)) && self.subqueries.iter().all(|q| same_everywhere(&q.plan));
        if !same || !(self.whole || same_everywhere(&self.top(n))) {
            return vec![];
        }
        // (an `own` step's rows are whole on every member, so its spread is `Whole`, never one of these: it is never dealt again)
        let reads = step_reads(&self.exchanges, &self.subqueries);
        (0..n).filter(|&k| reads[k].is_empty() && matches!(spread(&self.top(k), &mut vec![]), Some(Spread::Split | Spread::Ranged))).collect()
    }
}

/// Whether what every member has whole in `p` (`Spread::Whole`) comes out the same on each from the same rows in another order
/// (`by_rows`). Where `p` is split or kept by key, its rows differ from member to member, so the check goes down to the parts
/// that every member has whole.
fn same_everywhere(p: &Arc<dyn ExecutionPlan>) -> bool {
    match spread(p, &mut vec![]) {
        Some(Spread::Whole) => by_rows(p),
        _ => p.children().into_iter().all(same_everywhere),
    }
}

/// Why a query runs on one node after all (`PONDRA_DEBUG_SPREAD=1` prints it on stderr).
pub fn refused<T>(why: impl std::fmt::Display) -> Option<T> {
    if crate::env::is_set("PONDRA_DEBUG_SPREAD") {
        eprintln!("spread: not spread: {why}");
    }
    None
}

/// Where rows go between two steps of a shuffle: a hash exchange sends each row to the node its
/// key belongs to; a gather sends every node all of them (`everywhere`, `collected`).
/// `own`: every node already has all the rows (a table read whole) and keeps just its own keys' —
/// nothing moves, and a small table can meet a sliced one in an outer join by key. `whole`: an
/// all-gather of `plan`'s own output, partition by partition (the other kinds exchange what is
/// below them, standing in for an operator that moves rows). Both: `plan`'s own output, which every
/// node has whole, worked out and kept by the first member alone (a union's branch beside spread ones).
#[derive(Clone)]
struct Exchange {
    plan: Arc<dyn ExecutionPlan>,
    own: bool,
    whole: bool,
}

/// Let the loads this node's scans of `job` started go now, not when the kept job is forgotten (`hot::open_gates`): its
/// plan's, and its scalar subqueries', which are planned with it and kept apart from it (`hoist`). A subquery's scans held
/// theirs until the job was forgotten, and a table's share it reads is one load with the plan's own (`hot`'s `busy`):
/// TPC-DS q14, whose `avg_sales` reads every sales table, run 5 times in a row on 3 local nodes, left its members 13 and
/// 12 files waiting throughout, and its sixth run read store_sales, catalog_sales and date_dim from their files on both
/// members, while the coordinator read them from memory (12-06, SF10).
fn loads_go(job: &Job) {
    std::iter::once(&job.plan).chain(job.subqueries.iter().map(|q| &q.plan)).for_each(crate::hot::open_gates);
}

/// The plan with its scalar subqueries taken out, and the subqueries (innermost first). An
/// operator that answers them (`ScalarSubqueryExec`) does it when its step runs, and whatever uses
/// the answer may sit in an earlier step, below a shuffle — TPC-H q22 filters customers by an
/// `avg` before shuffling them. So a shuffle answers them itself, on every node, as soon as the
/// exchanges they need are done, and the expressions that use them (which hold the same answer
/// slots) find the answers whichever step they run in.
type Hoisted = (Arc<dyn ExecutionPlan>, SubqueryIndex, ScalarSubqueryResults);

fn hoist(plan: Arc<dyn ExecutionPlan>) -> Result<(Arc<dyn ExecutionPlan>, Vec<Hoisted>)> {
    use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
    let mut found = vec![];
    let plan = crate::optimize::execs_up(plan, &mut |p| {
        let Some(s) = p.downcast_ref::<ScalarSubqueryExec>() else { return Ok(Transformed::no(p)) };
        found.extend(s.subqueries().iter().map(|q| (q.plan.clone(), q.index, s.results().clone())));
        Ok(Transformed::yes(s.input().clone()))
    })?;
    Ok((plan.data, found))
}

/// A join that keeps its left side by looking at all of its right one (left, semi, anti, full), planned
/// to collect the left side, where that doesn't split correctly: shuffled by its key instead, both
/// sides (a side read whole keeps just its own keys' rows: `own`). Without it the whole query goes
/// to the plan that shuffles every join — TPC-H q17's and q21's `EXISTS` moved all of `lineitem`
/// two or three times over for one such join, and TPC-DS q97's full join of two grouped sides sent
/// both sales tables across by their date key to meet 366 dates. Only a join that fails as it is
/// changes, so a plan that split before splits the same way now.
fn by_key(plan: Arc<dyn ExecutionPlan>, parts: usize) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::common::JoinType::*;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::repartition::RepartitionExec;
    Ok(crate::optimize::execs_up(plan, &mut |p| {
        let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
        let fails = || spread(j.left(), &mut vec![]).is_some() && spread(j.right(), &mut vec![]).is_some() && spread(&p, &mut vec![]).is_none();
        if *j.partition_mode() != PartitionMode::CollectLeft || !matches!(j.join_type(), Left | LeftSemi | LeftAnti | LeftMark | Full) || j.null_aware || !fails() {
            return Ok(Transformed::no(p));
        }
        let left = if j.left().name() == "CoalescePartitionsExec" { j.left().children()[0] } else { j.left() };
        let hash = |side: &Arc<dyn ExecutionPlan>, keys| RepartitionExec::try_new(side.clone(), Partitioning::Hash(keys, parts)).map(|r| Arc::new(r) as Arc<dyn ExecutionPlan>);
        let sides = vec![hash(left, j.on().iter().map(|k| k.0.clone()).collect())?, hash(j.right(), j.on().iter().map(|k| k.1.clone()).collect())?];
        Ok(Transformed::yes(j.builder().with_partition_mode(PartitionMode::Partitioned).with_new_children(sides)?.recompute_properties().reset_state().build_exec()?))
    })?.data)
}

/// A window over all rows (`rank() OVER (ORDER BY …)`, no PARTITION BY) over rows spread across the nodes: TPC-DS q49
/// ranks each channel's items by their return ratio, its items grouped by a shuffle. DataFusion sorts each partition and
/// merges them in order (`SortPreservingMergeExec`), which is all the rows on one node only, so the query ran on one node:
/// 0.56x on 3 nodes (12-04). The merge becomes a sort of all the rows over their gather, which `spread` sends to every
/// node, and each node ranks them alike: what a window over all rows ranks has been grouped, so it is small, and the
/// guard weighs what it sends (`Job::pays`). Only a window that fails as it is, and splits so, changes.
fn sorted_everywhere(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::{coalesce_partitions::CoalescePartitionsExec, sorts::sort::SortExec, sorts::sort_preserving_merge::SortPreservingMergeExec};
    Ok(crate::optimize::execs_up(plan, &mut |p| {
        if !matches!(p.name(), "BoundedWindowAggExec" | "WindowAggExec") || spread(&p, &mut vec![]).is_some() {
            return Ok(Transformed::no(p));
        }
        let mut path = vec![p.clone()]; // (through what only counts a window's memory: `held.rs`)
        while matches!(path[path.len() - 1].children()[..], [c] if matches!(c.name(), "HeldInExec" | "HeldOutExec" | "LeanExec")) {
            path.push(path[path.len() - 1].children()[0].clone());
        }
        // (its input in order in one partition: each partition sorted, then merged in order, or one partition sorted)
        let below = path[path.len() - 1].children()[0].clone();
        let Some(order) = below.output_ordering().filter(|_| below.output_partitioning().partition_count() == 1 && below.fetch().is_none()).cloned() else {
            return Ok(Transformed::no(p));
        };
        let gathered = match below.downcast_ref::<SortPreservingMergeExec>() {
            Some(m) => m.input().clone(),
            None => below,
        };
        let mut new: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(order, Arc::new(CoalescePartitionsExec::new(gathered))));
        for up in path.iter().rev() {
            new = replace_children_if_necessary(up.clone(), vec![new])?;
        }
        Ok(match spread(&new, &mut vec![]) {
            Some(_) => Transformed::yes(new),
            None => Transformed::no(p),
        })
    })?.data)
}

/// One scalar subquery's answer, worked out from its plan: NULL for no row, an error for two.
async fn scalar(plan: Arc<dyn ExecutionPlan>, ctx: Arc<datafusion::execution::TaskContext>) -> Result<datafusion::common::ScalarValue> {
    let schema = plan.schema();
    let rows = datafusion::physical_plan::collect(plan, ctx).await?;
    let rows: Vec<&RecordBatch> = rows.iter().filter(|b| b.num_rows() > 0).collect();
    Ok(match rows[..] {
        [] => datafusion::common::ScalarValue::try_from(schema.field(0).data_type())?,
        [b] if b.num_rows() == 1 => datafusion::common::ScalarValue::try_from_array(b.column(0), 0)?,
        _ => bail!("a scalar subquery returned more than one row"),
    })
}

/// How a plan's rows are spread over the nodes when each node runs it on its share.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Spread {
    Whole,  // every node has all of them (a table read whole)
    Split,  // each node has its own (a table sliced)
    Keyed,  // …and a key's rows are all on one node (after a hash exchange)
    Ranged, // each node has its own, by ranges of a key the tables share (`ranges.rs`): every row
            // with a given value of it is on one node, whichever table it came from
}

/// The spread of `p`'s output if every operator in it stays correct run this way, else None.
/// Collects the exchanges, bottom-up.
fn spread(p: &Arc<dyn ExecutionPlan>, exchanges: &mut Vec<Exchange>) -> Option<Spread> {
    use Spread::*;
    // (a WITH query named twice, held once: each node would draw its own rows, so the query runs whole on one node; `Whole`
    // would give it to every node, and a step over whole inputs is `Whole` before its name is looked at)
    if p.downcast_ref::<crate::reuse::ReuseExec>().is_some_and(|r| r.once()) {
        return refused("a WITH query named twice, held once, runs whole on one node");
    }
    match p.name() {
        "ShareExec" => return Some(if p.downcast_ref::<ShareExec>()?.range.is_some() { Ranged } else { Split }),
        "WholeExec" => return Some(Whole),
        _ => {}
    }
    let (mut kids, mut below_input) = (vec![], 0..0);
    for (i, c) in p.children().into_iter().enumerate() {
        let before = exchanges.len();
        kids.push(spread(c, exchanges)?);
        if i == 0 {
            below_input = before..exchanges.len();
        }
    }
    let line = displayable(p.as_ref()).one_line().to_string();
    let has = |s: &str| line.contains(s);
    let one = kids.first().copied();
    let single = p.children().first().is_some_and(|c| c.output_partitioning().partition_count() == 1);
    if hashed(p) && one? == Ranged && by_range(p.children()[0], &hash_keys(p), exchanges) {
        return Some(Ranged); // (a key's rows are on one node already: this stays within it)
    }
    if hashed(p) && one? != Whole && kept(p, exchanges).is_some() {
        return Some(Keyed); // (every row is on the node this would send it to: it repartitions within each)
    }
    if hashed(p) && one? != Whole {
        if has("preserve_order=true") {
            return refused(format!("{} (a shuffle keeps no order)", line.trim()));
        }
        add(exchanges, Exchange { plan: p.clone(), own: false, whole: false }); // (over a whole copy it stays within the node: shuffled, each row would arrive N times)
        return Some(Keyed);
    }
    if p.name() == "ScalarSubqueryExec" {
        // Every node works out the same answer to each subquery, and whatever uses the answer must
        // run in the same step as this — not below a shuffle, where it would run before it exists.
        let used_below = exchanges[below_input].iter().any(|x| crate::optimize::any_exec(&x.plan, &mut |n| displayable(n.as_ref()).one_line().to_string().contains("scalar_subquery(")));
        return (kids[1..].iter().all(|k| *k == Whole) && !used_below).then_some(one?).or_else(|| refused(format!("{} over {kids:?}", line.trim())));
    }
    if !kids.is_empty() && kids.iter().all(|k| *k == Whole) {
        return Some(Whole); // (every node computes the same)
    }
    match p.name() {
        "DataSourceExec" | "EmptyExec" | "PlaceholderRowExec" => Some(Whole),
        "ProjectionExec" | "FilterExec" | "UnnestExec" | "CoalesceBatchesExec" | "CooperativeExec" | "LocalLimitExec" => one,
        "HeldInExec" | "HeldOutExec" | "LeanExec" | "HeldValuesExec" | "HeldValuesInExec" => one, // (a window's memory counted: its rows as they are; a sort's output as it is; a median's held values)
        "ReuseExec" => one, // (a copy held for its uses on this node, its own share: `stays`)
        "async_func" => one, // (AsyncFuncExec: a Python or Flight function, row by row: each node its own rows, through its own workers)
        // (within a node — and a limit within one node, over rows spread across them all, is wrong)
        "CoalescePartitionsExec" | "SortPreservingMergeExec" => (!has("fetch=")).then_some(one?),
        "RepartitionExec" => one,
        "AggregateExec" if has("mode=Partial,") => one,
        "AggregateExec" if has("mode=FinalPartitioned,") || has("mode=SinglePartitioned,") => match one? {
            Keyed | Whole => one,
            // (grouped by the key, among others; a grouping set without it has a group's rows on every node)
            Ranged => (one_set(p) && by_range(p.children()[0], &group_keys(p), exchanges)).then_some(Ranged),
            Split => None,
        },
        "AggregateExec" => everywhere(p, exchanges), // (a final aggregate over all rows)
        // (each group's first row, in a GROUP BY's two steps: `first_rows`)
        "FirstRowsExec" if has("FirstRowsExec: some ") => one,
        "FirstRowsExec" => match one? {
            Whole => one,
            Keyed if !single => one, // (one partition asks for no exchange: a group's rows may be on every node)
            Keyed => None,
            Ranged => by_range(p.children()[0], &group_keys(p), exchanges).then_some(Ranged),
            Split => None,
        },
        "HashJoinExec" if kids[..] == [Ranged, Ranged] && meets(p, exchanges) => Some(Ranged), // (collected or partitioned alike)
        "HashJoinExec" if has("mode=Partitioned,") => keys_sent(p, exchanges).and_then(|_| join(&line, kids[0], kids[1], true)).or_else(|| {
            // A side read whole on every node where each node must hold only its own keys (the
            // kept side of an outer, semi or anti join): every node keeps its own share of it.
            let whole = match (kids[0], kids[1]) {
                (Whole, Keyed) => p.children()[0],
                (Keyed, Whole) => p.children()[1],
                _ => return None,
            };
            hashed(whole).then(|| add(exchanges, Exchange { plan: whole.clone(), own: true, whole: false }))?;
            join(&line, Keyed, Keyed, true)
        }),
        "HashJoinExec" | "CrossJoinExec" | "NestedLoopJoinExec" | "RangeJoinExec" => join(&line, kids[0], kids[1], false).or_else(|| collected(p, &line, &kids, exchanges)),
        "AsOfJoinExec" => asof(p, &line, &kids, exchanges),
        // (INTERSECT ALL and EXCEPT ALL by counting, `set_all.rs`: each node counts and takes only its own keys' copies, so
        // both sides shuffled by every column; a whole side beside a split one would be counted on every node)
        "CountsExec" if kids[..] == [Ranged, Ranged] && counts_meet(p, exchanges) => Some(Ranged),
        // (…and keyed only when it counts each partition alone, as a hash join is only when partitioned: 11-29 audit L5)
        "CountsExec" => (kids[..] == [Keyed, Keyed] && p.downcast_ref::<crate::set_all::CountsExec>().is_some_and(|c| c.partitioned())).then_some(Keyed),
        "SortMergeJoinExec" | "SortMergeJoin" => join(&line, kids[0], kids[1], true),
        // (every node's own rows of each input. A branch every node has whole, beside branches spread over them, would
        // repeat once a node: the first member alone keeps its rows (`Exchange::own`), and nothing moves. TPC-DS q27's
        // and q36's rollups, their totals worked out whole beside their groups shuffled by key, ran on one node: 12-06)
        "UnionExec" => {
            for (c, _) in p.children().into_iter().zip(&kids).filter(|(_, k)| **k == Whole) {
                add(exchanges, Exchange { plan: c.clone(), own: true, whole: true });
            }
            Some(Split)
        }
        "InterleaveExec" => kids.iter().all(|k| *k == Keyed).then_some(Keyed),
        "SortExec" | "SortExec(TopK)" if has("preserve_partitioning=[true]") => one,
        // (a sort of all the rows over their gather, below a window over them all, `sorted_everywhere`: every node is sent
        // all of them, an all-gather, and sorts them alike)
        "SortExec" if !has("fetch=") && p.children()[0].name() == "CoalescePartitionsExec" => {
            let g = p.children()[0];
            (!displayable(g.as_ref()).one_line().to_string().contains("fetch=")).then(|| add(exchanges, Exchange { plan: g.clone(), own: false, whole: true }))?;
            Some(Whole)
        }
        "SortExec" | "SortExec(TopK)" | "GlobalLimitExec" => (one? == Whole).then_some(Whole),
        // (a ranking's top K of each partition, `optimize::LoneRanking`, keeps them as its window does: each partition's rows on one node)
        "BoundedWindowAggExec" | "WindowAggExec" | "PartitionedTopKExec" => match single {
            true => (one? == Whole).then_some(Whole), // (a window over all rows)
            false => matches!(one?, Keyed | Whole).then_some(one?),
        },
        _ => None,
    }
    .or_else(|| refused(format!("{} over {kids:?}", line.trim())))
}

/// Whether what `p` makes depends on its rows alone, not on the order they come in: a list of what may, not of what may not.
/// Once a lost member's scans are dealt again (`dealt_again`), some live members hold pieces of the first dealing and others of
/// the second, the same rows in another order. An operator that breaks a tie by the order of its input (a window, a top K,
/// a LIMIT, `first_value`, `array_agg`, `any_value`) would keep other rows from each, so a row would count twice or not at
/// all; one this list doesn't know keeps the lost part whole on one stand-in, which is only slower. Not `order_sensitivity()`:
/// DataFusion 55's says every aggregate without an ORDER BY is insensitive, `array_agg` included. DOUBLE sums are order-free
/// here (`fsum.rs`, `fvar.rs`); a DISTINCT one isn't. A top K or a limit carries a `fetch()` (`SortExec(TopK)`, a coalesce
/// with one), which is what keeps it off the list; `PartitionedTopKExec` reports none, but it isn't on the list either.
fn by_rows(p: &Arc<dyn ExecutionPlan>) -> bool {
    if matches!(p.name(), "ShareExec" | "WholeExec") {
        return true;
    }
    p.fetch().is_none() && p.children().into_iter().all(by_rows) && (BY_ROWS_OPS.contains(&p.name()) || by_rows_aggregate(p))
}

/// The operators `by_rows` lets through, whatever their rows' order: each one's output is a function of its input's rows.
const BY_ROWS_OPS: &[&str] = &[
    "DataSourceExec", "EmptyExec", "PlaceholderRowExec", "ProjectionExec", "FilterExec", "CoalesceBatchesExec",
    "CooperativeExec", "CoalescePartitionsExec", "SortPreservingMergeExec", "RepartitionExec", "UnionExec", "InterleaveExec",
    "UnnestExec", "SortExec", "ReuseExec", "HeldInExec", "HeldOutExec", "LeanExec", "HashJoinExec", "CrossJoinExec",
    "NestedLoopJoinExec", "RangeJoinExec",
];

/// The aggregates `by_rows` lets through with or without DISTINCT: `count`, `min`, `max` (names as the plan carries them).
const BY_ROWS_ANY: &[&str] = &["count", "min", "max", crate::one_set::NAME]; // (the last: several distinct counts of one column)

/// The aggregates `by_rows` lets through without DISTINCT: `sum` (`fsum.rs`'s, whose DOUBLE sums are order-free), `avg` (its
/// name is a literal in `avg.rs`), the boolean and bit ones, and the variances and deviations `fvar.rs` registers, under the
/// names their functions carry (`var_samp` is DataFusion's `var`; its alias `variance` never reaches a plan).
const BY_ROWS_PLAIN: &[&str] = &[
    "sum", "avg", "bool_and", "bool_or", "bit_and", "bit_or", "bit_xor", "var", "var_pop", "stddev", "stddev_pop",
];

/// An aggregate `by_rows` lets through: no limit (a top K's), and every function in it on the list for its DISTINCT-ness.
fn by_rows_aggregate(p: &Arc<dyn ExecutionPlan>) -> bool {
    use datafusion::physical_plan::aggregates::AggregateExec;
    let Some(a) = p.downcast_ref::<AggregateExec>() else { return false };
    a.limit_options().is_none() && a.aggr_expr().iter().all(|e| {
        let name = e.fun().name();
        BY_ROWS_ANY.contains(&name) || (!e.is_distinct() && BY_ROWS_PLAIN.contains(&name))
    })
}

/// Does `p` run within one step on every node, each node its own share or a whole copy, nothing exchanged in it: a
/// subplan named more than once that a node may hold from the step that runs it to the steps that read it (`reuse`).
pub(crate) fn stays(p: &Arc<dyn ExecutionPlan>) -> bool {
    let mut exchanges = vec![];
    spread(p, &mut exchanges).is_some() && exchanges.is_empty()
}

/// May a subplan named more than once be held by every node, each its own share, across the exchanges in it, from the
/// step that makes it to the steps that read it (`reuse`)? Those exchanges run once for every use (`reuse::alike`,
/// `add`), as one node groups a CTE named three times once. TPC-DS q57's `v1`, grouped by a shuffle and ranked by another,
/// was held below its first shuffle (`stays`), so it was shuffled, grouped and ranked again for each of its three uses:
/// 0.99x on 3 nodes (12-05). But not where a join reads an exchange in the step that reads the copy: which use's step
/// runs it first isn't known, and a shuffled join is adapted for its own step (`skew.rs`, `join_filters.rs`).
pub(crate) fn holds(p: &Arc<dyn ExecutionPlan>) -> bool {
    // (a join in the copy's last step with an exchange below it, which an earlier step runs)
    fn joined(p: &Arc<dyn ExecutionPlan>, exchanges: &[Exchange]) -> bool {
        let exchanged = |n: &Arc<dyn ExecutionPlan>| exchanges.iter().any(|x| Arc::ptr_eq(&x.plan, n));
        match exchanged(p) {
            true => false,
            false => (p.name().contains("Join") && crate::optimize::any_exec(p, &mut |n| exchanged(n))) || p.children().into_iter().any(|c| joined(c, exchanges)),
        }
    }
    let mut exchanges = vec![];
    spread(p, &mut exchanges).is_some() && !joined(p, &exchanges)
}

/// Exchange `x` added, unless it is there already: the exchanges in a copy held for its uses (`holds`) are one plan
/// wherever it is used (`reuse::alike`), and run once.
fn add(exchanges: &mut Vec<Exchange>, x: Exchange) {
    if !exchanges.iter().any(|e| Arc::ptr_eq(&e.plan, &x.plan) && (e.own, e.whole) == (x.own, x.whole)) {
        exchanges.push(x);
    }
}

/// A join over rows spread across the nodes (the left side builds, the right probes). Whatever a
/// join emits for a row by looking at *all* of the other side — an outer join's unmatched rows, a
/// semi or anti join's answer, a mark — needs that other side whole on every node, or both sides
/// shuffled by the key. Rows it emits only on a match are right either way.
fn join(line: &str, l: Spread, r: Spread, partitioned: bool) -> Option<Spread> {
    use Spread::*;
    let kind = line.split("join_type=").nth(1).map_or("Inner", |t| t.split(|c: char| !c.is_alphanumeric()).next().unwrap_or(""));
    let (left_needs_all_right, right_needs_all_left) = match kind {
        "Inner" => (false, false),
        "Left" | "LeftSemi" | "LeftAnti" | "LeftMark" => (true, false),
        "Right" | "RightSemi" | "RightAnti" | "RightMark" => (false, true),
        "Full" => (true, true),
        _ => return None,
    };
    match (l, r) {
        (Whole, Whole) => Some(Whole),
        // (a key's rows meet on one node — but NOT IN must see a NULL wherever it is)
        (Keyed, Keyed) if partitioned && !line.contains("null_aware") => Some(Keyed),
        (Whole, x) if !left_needs_all_right => Some(x),
        (x, Whole) if !right_needs_all_left => Some(if x == Keyed && !partitioned { Split } else { x }),
        _ => None,
    }
}

/// Whether any of `keys` (expressions over `p`'s output) is a key the tables are sliced by the
/// ranges of, passed through unchanged from the slice (`ShareExec`) — through projections,
/// filters, aggregations' groups and joins, and through no exchange (`sent`, those found below so
/// far). Rows equal in it are then on one node.
fn by_range(p: &Arc<dyn ExecutionPlan>, keys: &[Arc<dyn datafusion::physical_plan::PhysicalExpr>], sent: &[Exchange]) -> bool {
    use datafusion::physical_expr::expressions::Column;
    keys.iter().any(|k| k.downcast_ref::<Column>().is_some_and(|c| ranged(p, c.index(), sent)))
}

/// Whether column `i` of `p`'s output is the key a slice below it is cut by the ranges of. Not
/// past an exchange: a join's side sent to every node (`collected`) or shuffled holds rows of
/// any range on each node, wherever its slice had them (TPC-DS q64 at SF10, 12-01: customer
/// sent to every node, then the demographics met on its `c_current_cdemo_sk` where they were).
fn ranged(p: &Arc<dyn ExecutionPlan>, i: usize, sent: &[Exchange]) -> bool {
    use datafusion::physical_plan::{aggregates::AggregateExec, filter::FilterExec, joins::HashJoinExec, projection::ProjectionExec};
    if sent.iter().any(|x| Arc::ptr_eq(&x.plan, p)) {
        return false;
    }
    let one = |e: &Arc<dyn datafusion::physical_plan::PhysicalExpr>, below: &Arc<dyn ExecutionPlan>| by_range(below, std::slice::from_ref(e), sent);
    if let Some(s) = p.downcast_ref::<ShareExec>() {
        return s.range.as_ref().is_some_and(|r| p.schema().fields().get(i).is_some_and(|f| f.name() == r));
    }
    if let Some(x) = p.downcast_ref::<ProjectionExec>() {
        return x.expr().get(i).is_some_and(|e| one(&e.expr, x.input()));
    }
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        return ranged(f.input(), f.projection().as_ref().map_or(Some(i), |cols| cols.get(i).copied()).unwrap_or(usize::MAX), sent);
    }
    // (not through grouping sets, as `hashed_from`: their NULLs, and the `()` total, are made on every node)
    if let Some(a) = p.downcast_ref::<AggregateExec>() {
        return a.group_expr().is_single() && a.group_expr().expr().get(i).is_some_and(|(e, _)| one(e, a.input()));
    }
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        use datafusion::common::{JoinSide, JoinType::*};
        let i = j.projection.as_ref().map_or(Some(i), |cols| cols.get(i).copied());
        let (_, columns) = datafusion::physical_plan::joins::utils::build_join_schema(&j.left().schema(), &j.right().schema(), j.join_type());
        // (not a side an outer join pads with NULLs: those NULLs sit wherever the other side's
        // unmatched rows do, not with the first range's)
        return i.and_then(|i| columns.get(i)).is_some_and(|c| match (c.side, j.join_type()) {
            (JoinSide::Left, Right | Full) | (JoinSide::Right, Left | Full) | (JoinSide::None, _) => false,
            (JoinSide::Left, _) => ranged(j.left(), c.index, sent),
            (JoinSide::Right, _) => ranged(j.right(), c.index, sent),
        });
    }
    matches!(p.name(), "CoalesceBatchesExec" | "CooperativeExec" | "RepartitionExec" | "CoalescePartitionsExec" | "SortExec" | "FirstRowsExec" | "LeanExec" | "HeldValuesExec" | "HeldValuesInExec" | "SortPreservingMergeExec" | "CountsExec") && ranged(p.children()[0], i, sent)
}

/// Whether hash repartition `p` would send every row to the node it is on already: its keys, in order, are the keys
/// of one hash exchange below it over as many partitions, each passed up unchanged (`hashed_from`), so each row hashes
/// as it did there, and that exchange put it on this node. TPC-DS q35's customers, kept by their key on every node
/// (an `own` exchange) and joined to their demographics read whole, were shuffled by that key twice more, each time to
/// where they were: two steps of its seven that moved nothing, each started only once the steps before it had ended
/// (`segments`: 12-06, SF10 on 3 nodes). That exchange, by its place in `sent`.
fn kept(p: &Arc<dyn ExecutionPlan>, sent: &[Exchange]) -> Option<usize> {
    use datafusion::physical_expr::expressions::Column;
    let Partitioning::Hash(keys, parts) = p.output_partitioning() else { return None };
    if !hashed(p) {
        return None;
    }
    let from: Vec<(usize, usize)> = keys.iter().map(|k| hashed_from(p.children()[0], k.downcast_ref::<Column>()?.index(), sent)).collect::<Option<_>>()?;
    let (x, _) = *from.first()?;
    let Partitioning::Hash(theirs, their_parts) = sent[x].plan.output_partitioning() else { return None };
    (their_parts == parts && theirs.len() == keys.len() && from.into_iter().enumerate().all(|(at, f)| f == (x, at))).then_some(x)
}

/// The exchanges of `region` whose rows a repartition above them keeps where they were sent (`kept`): no join of
/// theirs may adapt (`skew::adapt`), as its side that stays would leave its rows on the nodes that made them.
fn relied(region: &Arc<dyn ExecutionPlan>, exchanges: &[Exchange]) -> Vec<usize> {
    let mut out = vec![];
    let _ = crate::optimize::execs_seen(region, &mut |n| {
        if hashed(n) && !exchanges.iter().any(|x| Arc::ptr_eq(&x.plan, n)) {
            out.extend(kept(n, exchanges));
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    out
}

/// Join `p`'s build side, kept where it was (`kept`), sent after all where its keys would filter its shuffled probe
/// side's scans and waiting for them pays (`filters`, `worth_waiting`): its rows go nowhere, but its keys keep the
/// probe's from going. TPC-DS q35's customers who bought in stores, joined to their demographics, kept most of its
/// catalog sales from being shuffled to meet them (12-06, SF10 on 3 nodes: 0.6 M rows of 1.6 M).
fn keys_sent(p: &Arc<dyn ExecutionPlan>, exchanges: &mut Vec<Exchange>) -> Option<()> {
    let j = p.downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>()?;
    let probe = exchanges.iter().find(|x| Arc::ptr_eq(&x.plan, j.right()));
    let filters = probe.is_some_and(|x| !x.own && !x.whole && hashed(&x.plan)) && crate::join_filters::allowed(j) && worth_waiting(j.left(), j.right());
    if filters && !exchanges.iter().any(|x| Arc::ptr_eq(&x.plan, j.left())) && kept(j.left(), exchanges).is_some() {
        add(exchanges, Exchange { plan: j.left().clone(), own: false, whole: false });
    }
    Some(())
}

/// Which hash exchange below `p` (`sent`, those found so far) column `i` of `p`'s output is a key of, as it hashed it,
/// and where among its keys: passed up unchanged through projections, filters, aggregations' groups and joins, and
/// through no exchange. Every row is then on the node that exchange sent its key to. Not through grouping sets (each
/// node makes their NULLs), a side an outer join pads with NULLs (they sit with the other side's unmatched rows), or
/// a join of two shuffled sides: one may go whole to every node after all, or share out a hot partition (`skew::adapt`),
/// and the other's rows then stay where they were made.
fn hashed_from(p: &Arc<dyn ExecutionPlan>, i: usize, sent: &[Exchange]) -> Option<(usize, usize)> {
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::{aggregates::AggregateExec, filter::FilterExec, joins::HashJoinExec, projection::ProjectionExec};
    let below = |e: &Arc<dyn datafusion::physical_plan::PhysicalExpr>, c: &Arc<dyn ExecutionPlan>| hashed_from(c, e.downcast_ref::<Column>()?.index(), sent);
    if let Some(k) = sent.iter().position(|x| Arc::ptr_eq(&x.plan, p)) {
        let Partitioning::Hash(on, _) = p.output_partitioning() else { return None };
        return on.iter().position(|e| e.downcast_ref::<Column>().is_some_and(|c| c.index() == i)).filter(|_| !sent[k].whole).map(|at| (k, at));
    }
    if let Some(x) = p.downcast_ref::<ProjectionExec>() {
        return below(&x.expr().get(i)?.expr, x.input());
    }
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        return hashed_from(f.input(), f.projection().as_ref().map_or(Some(i), |cols| cols.get(i).copied())?, sent);
    }
    if let Some(a) = p.downcast_ref::<AggregateExec>() {
        return a.group_expr().is_single().then(|| a.group_expr().expr().get(i)).flatten().and_then(|(e, _)| below(e, a.input()));
    }
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        use datafusion::common::{JoinSide, JoinType::*};
        let shuffled = |c: &Arc<dyn ExecutionPlan>| sent.iter().any(|x| Arc::ptr_eq(&x.plan, c) && !x.own && !x.whole);
        if shuffled(j.left()) && shuffled(j.right()) {
            return None;
        }
        let i = j.projection.as_ref().map_or(Some(i), |cols| cols.get(i).copied())?;
        let (_, columns) = datafusion::physical_plan::joins::utils::build_join_schema(&j.left().schema(), &j.right().schema(), j.join_type());
        return match (columns.get(i)?, j.join_type()) {
            (c, Right | Full) if c.side == JoinSide::Left => None,
            (c, Left | Full) if c.side == JoinSide::Right => None,
            (c, _) if c.side == JoinSide::Left => hashed_from(j.left(), c.index, sent),
            (c, _) if c.side == JoinSide::Right => hashed_from(j.right(), c.index, sent),
            _ => None,
        };
    }
    let through = matches!(p.name(), "CoalesceBatchesExec" | "CooperativeExec" | "RepartitionExec" | "CoalescePartitionsExec" | "SortExec" | "FirstRowsExec" | "LeanExec" | "HeldValuesExec" | "HeldValuesInExec" | "SortPreservingMergeExec");
    through.then(|| hashed_from(p.children()[0], i, sent)).flatten()
}

/// A join of two sides cut by the same ranges that runs where the rows are: a pair of its keys is
/// the key on both sides, so every row that meets another is on the same node (NOT IN aside: a
/// NULL anywhere empties it, and only the first range holds NULLs).
fn meets(p: &Arc<dyn ExecutionPlan>, sent: &[Exchange]) -> bool {
    let Some(j) = p.downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>() else { return false };
    !j.null_aware && j.on().iter().any(|(l, r)| by_range(j.left(), std::slice::from_ref(l), sent) && by_range(j.right(), std::slice::from_ref(r), sent))
}

/// INTERSECT ALL's or EXCEPT ALL's count (`CountsExec`) of two sides cut by the same ranges: a pair of its keys is the key
/// on both sides, so all of a row's copies, the left's and the right's, are on one node.
fn counts_meet(p: &Arc<dyn ExecutionPlan>, sent: &[Exchange]) -> bool {
    let Some(c) = p.downcast_ref::<crate::set_all::CountsExec>() else { return false };
    let (l, r) = c.keys();
    l.iter().zip(r).any(|(l, r)| by_range(p.children()[0], std::slice::from_ref(l), sent) && by_range(p.children()[1], std::slice::from_ref(r), sent))
}

/// A hash repartition's expressions; an aggregation's groups.
fn hash_keys(p: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
    match p.output_partitioning() {
        Partitioning::Hash(exprs, _) => exprs.clone(),
        _ => vec![],
    }
}

/// Does aggregate `p` group its rows once, not by several grouping sets (ROLLUP, CUBE), some of which leave a key out?
fn one_set(p: &Arc<dyn ExecutionPlan>) -> bool { p.downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>().is_some_and(|a| a.group_expr().is_single()) }

fn group_keys(p: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
    let Some(a) = p.downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>() else {
        return p.downcast_ref::<crate::first_rows::FirstRowsExec>().map_or(vec![], |f| f.keys().to_vec());
    };
    a.group_expr().expr().iter().map(|(e, _)| e.clone()).collect()
}

/// A join that collects its left side, where that side is spread across the nodes (a small table
/// sliced, or a big one filtered down): every node is sent all of it — DataFusion collects it
/// because it expects it to be small — and joins its own share of the other side against it. A
/// broadcast of a result rather than of a table; without it both sides would be shuffled.
fn collected(p: &Arc<dyn ExecutionPlan>, line: &str, kids: &[Spread], exchanges: &mut Vec<Exchange>) -> Option<Spread> {
    let c = p.children()[0];
    if line.contains("null_aware") && kids[1] != Spread::Whole && !exchanges.iter().any(|x| Arc::ptr_eq(&x.plan, p.children()[1])) {
        // NOT IN: a NULL anywhere in the subquery empties the answer, so every node needs all of
        // it — it is usually small — while each keeps its own share of the other side.
        let out = join(line, kids[0], Spread::Whole, false)?;
        add(exchanges, Exchange { plan: p.children()[1].clone(), own: false, whole: true });
        return Some(out);
    }
    if c.name() != "CoalescePartitionsExec" || kids[0] == Spread::Whole || displayable(c.as_ref()).one_line().to_string().contains("fetch=") {
        return None;
    }
    let out = join(line, Spread::Whole, kids[1], false)?;
    add(exchanges, Exchange { plan: c.clone(), own: false, whole: false });
    Some(out)
}

datafusion::common::extensions_options! {
    /// The nodes a step of a spread query runs on, where its joins may build one table each (`How::Ranged`,
    /// `How::Broadcast`; `hashed_big`).
    pub struct Spreading {
        /// How many (0: not spread that way).
        pub nodes: usize, default = 0
    }
}

impl datafusion::common::config::ConfigExtension for Spreading {
    const PREFIX: &'static str = "pondra_spreading";
}

/// A join that builds one table, from a side spread over the nodes, has that side sent whole to every node (`collected`):
/// each node receives the others' shares of it and builds all of it, and probes its own share of the other side, which
/// never moves. Hashing both sides by the key instead, each node receives the others' rows of its own keys of both, and
/// builds a node's share. Counting a row received or built alike, for `n` nodes, the first costs a node
/// `build * (2n - 1) / n` and the second `((build + probe) * (n - 1) + build * n) / n²`: the first is cheaper only while
/// `build * (2n - 1) < probe`, and past that the join hashes both sides (TPC-H q9's partsupp, q13's orders, each built
/// whole on every member at SF10). Decided from the whole tables' estimates (`ShareExec`), as every node has them, so
/// every node decides alike; run where `SharedBuilds` runs on one node, before the exchanges go in.
pub(crate) fn hashed_big(plan: Arc<dyn ExecutionPlan>, config: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    let n = config.extensions.get::<Spreading>().map_or(0, |s| s.nodes) as u64;
    if n < 2 {
        return Ok(plan);
    }
    crate::optimize::execs_down(plan, &mut |p| {
        let Some(j) = p.downcast_ref::<HashJoinExec>().filter(|j| *j.partition_mode() == PartitionMode::CollectLeft && !j.null_aware) else { return Ok(Transformed::no(p)) };
        let (Some(build), Some(probe)) = (crate::guard::bytes_out(j.left()), crate::guard::bytes_out(j.right())) else { return Ok(Transformed::no(p)) };
        if build.saturating_mul(2 * n - 1) < probe || !sends_whole(&p) {
            return Ok(Transformed::no(p));
        }
        Ok(Transformed::yes(j.builder().with_partition_mode(PartitionMode::Partitioned).build_exec()?))
    })
    .map(|t| t.data)
}

/// Whether a join that builds one table has its build side sent whole to every node (`collected`): a side spread over
/// them that its other side doesn't meet where it is (`join`; the same ranges of the key, `meets`). A side that can't be
/// told yet — an aggregate's, before the exchanges go in — counts as not: what it puts out is usually few rows.
fn sends_whole(p: &Arc<dyn ExecutionPlan>) -> bool {
    use Spread::*;
    let kids = p.children();
    let line = displayable(p.as_ref()).one_line().to_string();
    let mut sent = vec![];
    match (spread(kids[0], &mut sent), spread(kids[1], &mut sent).unwrap_or(Split)) {
        (None | Some(Whole), _) => false,
        (Some(Ranged), Ranged) if meets(p, &sent) => false,
        (Some(l), r) => join(&line, l, r, false).is_none(),
    }
}

/// A point-in-time join (`asof.rs`): each row of its left side looks up the rows of its key on
/// the right, all of them, so they must be where it is — the right side read whole, both sides
/// hashed by the key, or else the right side sent to every node.
fn asof(p: &Arc<dyn ExecutionPlan>, line: &str, kids: &[Spread], exchanges: &mut Vec<Exchange>) -> Option<Spread> {
    use Spread::*;
    let partitioned = line.contains("mode=Partitioned");
    let out = match (kids[0], kids[1]) {
        (k, Whole) => k, // (hashed alike: a whole copy's partition i holds the keys a node's partition i does)
        (Keyed, Keyed) if partitioned => Keyed,
        (k, _) if !partitioned => {
            add(exchanges, Exchange { plan: p.children()[1].clone(), own: false, whole: true });
            k
        }
        _ => return None,
    };
    Some(if out == Keyed { Split } else { out }) // (it reports no partitioning of its own)
}

/// A final aggregate over rows spread across the nodes — a scalar subquery's `avg`, a `max` over
/// groups. What reaches it is partial aggregates, a few rows per node, so every node is sent all
/// of them (an all-gather: the gather below becomes an exchange) and computes the same answer.
fn everywhere(p: &Arc<dyn ExecutionPlan>, exchanges: &mut Vec<Exchange>) -> Option<Spread> {
    let g = p.children()[0];
    let partial = |c: &Arc<dyn ExecutionPlan>| c.name() == "AggregateExec" && displayable(c.as_ref()).one_line().to_string().contains("mode=Partial,");
    if g.name() != "CoalescePartitionsExec" || !partial(g.children()[0]) {
        return None;
    }
    add(exchanges, Exchange { plan: g.clone(), own: false, whole: false });
    Some(Spread::Whole)
}

/// The plan's shape above its scans, which every node must plan alike.
fn shape(p: &Arc<dyn ExecutionPlan>) -> String {
    fn scan(p: &Arc<dyn ExecutionPlan>) -> bool {
        // (how a node reads a table — its partitions, gathered into one or not — depends on what it
        // holds in memory (`hot.rs`); only the exchanges have to line up)
        let leafish = matches!(p.name(), "DataSourceExec" | "EmptyExec" | "UnionExec" | "FilterExec" | "ProjectionExec" | "CoalesceBatchesExec" | "CooperativeExec" | "CoalescePartitionsExec");
        matches!(p.name(), "ShareExec" | "WholeExec") || (leafish || p.name() == "RepartitionExec" && !hashed(p)) && p.children().into_iter().all(scan)
    }
    if scan(p) {
        return format!("scan{:?}", p.schema().fields().iter().map(|f| f.name()).collect::<Vec<_>>());
    }
    let what = match p.name() {
        "RepartitionExec" => p.output_partitioning().to_string(),
        "AggregateExec" | "HashJoinExec" | "AsOfJoinExec" | "CountsExec" | "SortMergeJoinExec" | "SortExec" | "SortExec(TopK)" | "BoundedWindowAggExec" | "FirstRowsExec" => displayable(p.as_ref()).one_line().to_string(),
        name => name.to_string(),
    };
    // (an aggregate's partial state crosses the nodes in its own layout, which a release may change while its plan's line
    // stays the same: avg's and var's over DOUBLE and small integers did, 11-09 audit M12. In a cluster mid-upgrade the
    // shapes then differ, and the query runs on one node, ADR-039)
    let what = match p.downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>() {
        Some(a) => {
            let states = a.aggr_expr().iter().map(|e| e.state_fields().map(|fs| fs.iter().map(|f| f.data_type().to_string()).collect::<Vec<_>>().join(" "))).collect::<datafusion::common::Result<Vec<_>>>();
            format!("{} states=[{}]", what.trim_end(), states.map_or_else(|e| e.to_string(), |s| s.join(", ")))
        }
        None => what,
    };
    // (a subquery's answer, shown in the line, may differ in its last digit from node to node)
    let what = what.split("scalar_subquery(").enumerate().map(|(i, part)| if i == 0 { part } else { part.split_once(')').map_or(part, |(_, rest)| rest) }).collect::<Vec<_>>().join("scalar_subquery()");
    // (an aggregate's ordering_mode follows from the orders and constants below it, which depend on
    // how this node reads a table, as `scan` says: its groups, partitions and answer are the same)
    let what = match what.split_once(", ordering_mode=") {
        Some((head, tail)) => format!("{head}{}", tail.strip_prefix("PartiallySorted(").map_or(tail.trim_start_matches(char::is_alphanumeric), |t| t.split_once(')').map_or("", |(_, rest)| rest))),
        None => what,
    };
    format!("{}[{}]", what.trim(), p.children().iter().map(|c| shape(c)).collect::<Vec<_>>().join(", "))
}

/// For tests only: a step's first try on this node fails once, as a reply lost on the way does, and the
/// second try goes through. `var` names the setting that holds the step: `PONDRA_DEBUG_FAIL_STEP` fails
/// it after it has run, `PONDRA_DEBUG_FAIL_STEP_AFTER` after its buckets are kept.
fn fails_once(sh: &Shuffle, var: &str) -> Result<()> {
    if !sh.again && crate::env::parse::<usize>(var) == Some(sh.step) {
        bail!("step {} failed on purpose ({var})", sh.step);
    }
    Ok(())
}

/// One step of a shuffle on this node: the stage below exchange `step` (or, after the last
/// exchange, the last stage), over the buckets for this node of the exchanges right below it.
async fn step(lake: &Lake, s: &Slice, sh: &Shuffle, scope: &crate::rights::Scope) -> Result<(String, Vec<Spill>)> {
    let key = sh.key(); // (a stand-in's job for a member gone is its own: `Shuffle::key`)
    let open = held(lake, |held| {
        ensure!(!held.dropped.contains_key(&sh.id), "shuffle abandoned");
        Ok(held.jobs.get(&key).cloned())
    })??;
    let opens = async || match crate::env::is_set("PONDRA_DEBUG_OPEN_TWICE") {
        // (a test's race: two opens at once, as a retry beside a first try still planning makes them; the second's
        // answer, or its error, is not used)
        true => {
            let (first, _second) = futures::join!(Job::open(lake, s, scope), Job::open(lake, s, scope));
            first?.context("can't shuffle this plan here")
        }
        false => Job::open(lake, s, scope).await?.context("can't shuffle this plan here"),
    };
    let job = match (open, sh.step) {
        (Some(job), _) => job,
        // A streamed job's steps come at once, and any of them may be the first here: it opens the job, under the job's
        // own lock, and the others, waiting for it, find it open (or abandoned: `Job::open` checks under the same hold).
        // A stand-in's first step may be past step 0 too: with the pieces in the store, only the step its member was
        // gone in runs again (`run`).
        (None, _) if sh.streamed || sh.stands_in() => {
            let lock = opening(lake, &key)?;
            let _one = lock.lock().await;
            let open = held(lake, |held| {
                ensure!(!held.dropped.contains_key(&sh.id), "shuffle abandoned");
                Ok(held.jobs.get(&key).cloned())
            })??;
            let job = match open {
                Some(job) => Ok(job),
                None => opens().await,
            };
            held(lake, |held| held.opening.remove(&key))?;
            job?
        }
        (None, 0) => opens().await?,
        (None, _) => bail!("shuffle expired"),
    };
    job.touch();
    // A step past this node's exchanges: it planned the query with fewer than its coordinator did (a copy held here,
    // `reuse.rs`, that each use runs there), so it says so at once. A step that panics fails as any step does. Either
    // way its failure is put for the takes of its pieces: TPC-DS q47's members indexed past their 5 exchanges, panicked,
    // and the coordinator's own steps waited the whole `WAITED` for their pieces (603 s, GCP 12-06).
    let out = match sh.step <= job.exchanges.len() {
        true => futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(exchange_step(lake, &job, sh, s.analyze))).await.unwrap_or_else(|p| {
            let said = p.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| p.downcast_ref::<String>().cloned()).unwrap_or_default();
            Err(anyhow::anyhow!("step {} panicked here: {said}", sh.step))
        }),
        false => Err(anyhow::anyhow!("this member planned {} exchanges where its coordinator asks for step {}: the members planned the query apart", job.exchanges.len(), sh.step)),
    };
    if let (Err(e), true) = (&out, sh.step != job.exchanges.len()) {
        // (a take of this step's pieces waiting for them ends with its error: `pieces::kept_when`; pieces a try put
        // stay put, since a step is the same work every time)
        let failed = Err((crate::codes::of(e), format!("{e:#}")));
        job.steps.send_modify(|s| _ = s.put.entry(sh.step).or_insert(failed));
    }
    job.touch();
    out
}

/// `top`, a step's plan, with its join's filter across nodes offered to its scans where it is a join's probe side
/// (`join_filters`, step 11.8): the merged build keys it was given. One after another, a step that runs before them (a
/// probe side's step below its build side's) lets every row pass, its filter complete. At once (11.8b), the keys may
/// come while it runs (`told`): what its scans have not read yet is pruned by them, and its rows not yet sent dropped.
///
/// And each of the step's own joins offers its filter to the scans of its probe side within the step, as on one node
/// (`StepFilters`): a step's plan stops at its exchanges, leaves here (`received`), so no filter reaches an earlier step's.
/// Around that pushdown, as one node runs them around its own, a join's keys cut the rows an aggregate or a costly filter
/// on its probe side works on (`KeysBelow::in_step` just before, `KeysUnused` just after; step 11.8c): they cut only rows
/// the step itself reads. And as there, last, no part of a join waits for one nobody reads (`OneReport`), and a scan looks a
/// join's keys up before it hands its rows on (`KeysInScan::in_step`), or finds its rows by them (`KeysFirst::in_step`).
fn filtered(job: &Job, sh: &Shuffle, top: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    let state = job.ctx.state();
    let mut config = datafusion::common::config::ConfigOptions::clone(state.config_options());
    config.optimizer.enable_join_dynamic_filter_pushdown = state.config().get_extension::<StepFilters>().is_some_and(|f| f.0);
    let top = crate::keys_below::KeysBelow::in_step().optimize(top, &config)?;
    let top = match job.probes.get(&sh.step) {
        None => crate::join_filters::pushed(top, &config)?,
        Some(filter) => {
            let mut wait = None;
            match sh.filters.iter().find(|(k, _)| *k == sh.step) {
                Some((_, sent)) => give(job, sh.step, Some(sent))?,
                None if !sh.streamed => filter.mark_complete(),
                None => wait = (!sh.again && !sh.stands_in() && waits(job, sh.step)).then_some(KEYS_WAITED),
            }
            crate::join_filters::offered(top, filter.clone(), wait, &config)?
        }
    };
    let top = crate::one_report::OneReport.optimize(crate::keys_below::KeysUnused.optimize(top, &config)?, &config)?;
    let top = crate::kept_keys::KeysInScan::in_step().optimize(top, &config)?;
    Ok(crate::keys_first::KeysFirst::in_step().optimize(top, &config)?)
}

/// How long a probe step that waits for its join's build keys (`waits`) waits at most: past it, it runs as it would
/// have, reading them as they come.
const KEYS_WAITED: std::time::Duration = std::time::Duration::from_secs(10);

/// The nodes `whole_keys` has done, by address: each one with what it became.
type Rewritten = std::sync::Mutex<HashMap<usize, (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)>>;

/// `plan` with the keys of each join whose build side every node reads whole (a dimension filtered: TPC-DS q17's three
/// quarters of dates) offered to the scans of its probe side below an exchange, as one node's join offers its own: the
/// build keys are worked out here as the job opens, once, and are the same on every node, all of them. A step's own
/// joins offer theirs only to its own scans (`StepFilters`), so the scans of an earlier step read every row the join
/// then drops. TPC-DS q17 at SF10 on 3 nodes (local, 12-06): one node read 1.73 M rows of catalog_sales (14 row groups),
/// the members 14.4 M (117), shuffled them, and joined them to 274 dates. A join's below it are offered theirs first.
/// A node used in several places (a copy held for its uses, `reuse::alike`) is done once, in `done`, and stays one node
/// in all of them, so the exchanges in it still run once (`spread`).
fn whole_keys<'a>(ctx: &'a SessionContext, p: Arc<dyn ExecutionPlan>, done: &'a Rewritten) -> futures::future::BoxFuture<'a, Result<Arc<dyn ExecutionPlan>>> {
    Box::pin(async move {
        let at = Arc::as_ptr(&p) as *const () as usize;
        if let Some((_, d)) = done.lock().map_err(|_| anyhow::anyhow!("whole_keys: poisoned"))?.get(&at) {
            return Ok(d.clone());
        }
        let mut kids = vec![];
        for c in p.children() {
            kids.push(whole_keys(ctx, c.clone(), done).await?);
        }
        let new = replace_children_if_necessary(p.clone(), kids)?;
        let new = match new.downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>() {
            Some(j) => match whole_keys_offered(ctx, j).await? {
                Some(probe) => new.clone().replace_children(vec![j.left().clone(), probe], datafusion::physical_plan::ReplaceChildrenOptions::new(datafusion::physical_plan::ChildrenPropertiesMode::Recompute))?,
                None => new,
            },
            None => new,
        };
        // (`p` is kept with it, so no node made later takes its address while this pass runs)
        done.lock().map_err(|_| anyhow::anyhow!("whole_keys: poisoned"))?.insert(at, (p, new.clone()));
        Ok(new)
    })
}

/// Join `j`'s probe side with its build keys offered to its scans (`whole_keys`), or None where its build side isn't
/// read whole (or holds a subquery's answer, or what may answer otherwise each time), its probe side has no exchange,
/// or the keys wouldn't drop half of the probe side's or more: its build rows (its keys at most) under half the values its
/// key columns take there, as far as the plan tells (`values`), and a million at most, worked out once more here.
async fn whole_keys_offered(ctx: &SessionContext, j: &datafusion::physical_plan::joins::HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::physical_expr::expressions::{lit, Column, DynamicFilterPhysicalExpr};
    const MOST: usize = 1_000_000;
    fn whole(p: &Arc<dyn ExecutionPlan>) -> bool {
        let read = |n: &Arc<dyn ExecutionPlan>| matches!(n.name(), "CoalescePartitionsExec" | "CoalesceBatchesExec" | "ProjectionExec" | "FilterExec" | "LeanExec" | "WholeExec" | "DataSourceExec" | "CooperativeExec" | "EmptyExec" | "UnionExec")
            || n.name() == "RepartitionExec" && !hashed(n);
        let subquery = |n: &Arc<dyn ExecutionPlan>| displayable(n.as_ref()).one_line().to_string().contains("scalar_subquery(");
        !crate::optimize::any_exec(p, &mut |n| !read(n) || subquery(n)) && crate::optimize::any_exec(p, &mut |n| n.name() == "WholeExec") && !crate::reuse::answers_otherwise(p).unwrap_or(true)
    }
    let probe_columns: Option<Vec<usize>> = j.on().iter().map(|(_, r)| r.downcast_ref::<Column>().map(Column::index)).collect();
    let moves = crate::optimize::any_exec(j.right(), &mut |n| hashed(n));
    if !crate::join_filters::allowed(j) || !moves || !whole(j.left()) || rows(j.left()).is_none_or(|r| r > MOST) {
        return Ok(None);
    }
    let Some(values) = probe_columns.and_then(|c| values(j.right(), &c)) else { return Ok(None) };
    let config = ctx.state().config_options().as_ref().clone();
    let types = j.on().iter().map(|(l, _)| l.data_type(&j.left().schema())).collect::<datafusion::error::Result<Vec<_>>>()?;
    let mut keys = crate::join_filters::Keys::new(&types, config.optimizer.hash_join_inlist_pushdown_max_size)?;
    // (a copy of the build side, its state its own: the join builds from it again when its step runs)
    let mut built = datafusion::physical_plan::execute_stream(reset_plan_states(j.left().clone())?, ctx.task_ctx())?;
    let mut n = 0usize;
    while let Some(b) = futures::StreamExt::next(&mut built).await {
        let b = b?;
        n += b.num_rows();
        if n > MOST || n.saturating_mul(2) > values {
            return Ok(None);
        }
        let columns = j.on().iter().map(|(l, _)| l.evaluate(&b)?.into_array(b.num_rows())).collect::<datafusion::error::Result<Vec<_>>>()?;
        keys.add(&columns)?;
    }
    let probe: Vec<Arc<dyn datafusion::physical_expr::PhysicalExpr>> = j.on().iter().map(|(_, r)| r.clone()).collect();
    let filter = Arc::new(DynamicFilterPhysicalExpr::new(probe.clone(), lit(true)));
    filter.update(keys.filter(&probe, &j.right().schema(), config.optimizer.hash_join_inlist_pushdown_max_distinct_values)?)?;
    filter.mark_complete();
    // (the offer itself left out: its scans hold the filter, and the join drops the rows they couldn't)
    let offered = crate::join_filters::offered(j.right().clone(), filter, None, &config)?;
    Ok(Some(offered.children()[0].clone()))
}

/// Whether streamed probe step `step` waits for its join's merged build keys before it reads (`join_filters::OfferExec`):
/// when its build step runs at once with it (`segments`: the coordinator tells it once that step is in, `built`), and
/// its plans say the wait pays (`worth_waiting`).
fn waits(job: &Job, step: usize) -> bool {
    let Some(f) = job.filters.iter().find(|f| f.probe == step) else { return false };
    let together = job.runs.iter().any(|r| r.contains(&f.build) && r.contains(&f.probe));
    together && worth_waiting(&job.exchanges[f.build].plan, &job.exchanges[f.probe].plan)
}

/// Whether a probe step `probe` gains by waiting for the keys of build step `build`: the plans expect the build to fit
/// a Bloom filter that drops much (2 M rows or fewer), the probe to be four times its size or more, and the build to
/// keep at most half the rows of the tables it reads (`tables_rows`). The build then answers before long, and a probe joined
/// on those tables' keys, as a fact table on a dimension's, drops half its rows or more. A build of a whole table
/// passes every such probe row, and the probe would only have waited: TPC-H q13's all 1.5 M customers against its
/// orders, 1.90 s at once without the wait and 2.60 s with it (3 nodes, SF10, 12-04).
///
/// A build expected bigger still waits when its keys are few (`keys`): 2 M or fewer, and at most half the probe's
/// own (`distinct`), so the filter drops half the probe or more however many rows carry them. TPC-DS q82 and q37 at
/// SF10, 12-05: items filtered to 15 (1,020 by the plan's estimate), joined to a month of inventory, expected 2.6 M rows,
/// and every member shipped its whole share of store_sales (catalog_sales) to probe them: 53.5 MB at once on 3 nodes
/// against 0.5 MB one step after another, q82 1.26 s at once, 0.68 s one step after another, 0.43 s on one node.
pub(crate) fn worth_waiting(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> bool {
    let few = |b: usize| b <= 2_000_000 || keys(build).is_some_and(|k| k <= 2_000_000 && distinct(probe).is_some_and(|d| k.saturating_mul(2) <= d));
    matches!((rows(build), rows(probe)), (Some(b), Some(p)) if p >= b.saturating_mul(4) && b.saturating_mul(2) as u64 <= tables_rows(build) && few(b))
}

/// What `plan` is expected to put out, as DataFusion estimates it (computed down the plan: DataFusion 55's
/// `partition_statistics` of a plan's top says nothing of its inputs).
fn stats(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<datafusion::common::Statistics>> { crate::optimize::statistics(plan) }

fn rows(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> { stats(plan)?.num_rows.get_value().copied() }

/// The hash columns of an exchange's plan (its output partitioning's), by index: None if it doesn't hash by columns.
fn hashed_by(plan: &Arc<dyn ExecutionPlan>) -> Option<Vec<usize>> {
    use datafusion::physical_expr::expressions::Column;
    let Partitioning::Hash(on, _) = plan.output_partitioning() else { return None };
    on.iter().map(|e| e.downcast_ref::<Column>().map(Column::index)).collect()
}

/// How many keys a build exchange's plan hashes at most, as far as its plan tells (`values`, over its key columns).
fn keys(build: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    hashed_by(build)?.into_iter().try_fold(1usize, |n, i| Some(n.saturating_mul(values(build, &[i])?)))
}

/// How many keys a probe exchange's plan hashes, by its columns' distinct values (the catalog's, as its shares report
/// them: `ShareExec::new`); None where one isn't known.
fn distinct(probe: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let s = stats(probe)?;
    let n = hashed_by(probe)?.into_iter().try_fold(1usize, |n, i| Some(n.saturating_mul(*s.column_statistics.get(i)?.distinct_count.get_value()?)))?;
    Some(s.num_rows.get_value().map_or(n, |&r| n.min(r)))
}

/// The most values columns `columns` of `plan` can take together: the fewest rows any operator expects on the way down to
/// the columns' tables (columns take no more values than the rows they come in, and a join or a filter only drops values),
/// and their distinct values where they are known. Items filtered to 1,020 rows and joined to inventory carry at most 1,020
/// item keys, however many rows the join is expected to make; an item's brand, class and category, at most as many as
/// there are items. Columns from both sides of a join take at most each side's values times the other's. The way stops at
/// a table (`ShareExec`) and where it can't follow a column (a computed one, an aggregate, a union).
pub(crate) fn values(plan: &Arc<dyn ExecutionPlan>, columns: &[usize]) -> Option<usize> {
    use datafusion::common::JoinSide;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::{filter::FilterExec, joins::{utils::build_join_schema, HashJoinExec}, projection::ProjectionExec};
    let s = stats(plan);
    let here = [
        s.as_ref().and_then(|s| s.num_rows.get_value().copied()),
        s.as_ref().and_then(|s| columns.iter().try_fold(1usize, |n, &i| Some(n.saturating_mul(*s.column_statistics.get(i)?.distinct_count.get_value()?)))),
    ];
    let below = if plan.downcast_ref::<ShareExec>().is_some() {
        None // (a table's rows and values as the catalog has them: what this node's own scan below says may differ from another's)
    } else if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        let at: Option<Vec<usize>> = columns.iter().map(|&i| p.expr().get(i).and_then(|e| e.expr.downcast_ref::<Column>()).map(Column::index)).collect();
        at.and_then(|at| values(p.input(), &at))
    } else if let Some(f) = plan.downcast_ref::<FilterExec>() {
        let at: Option<Vec<usize>> = columns.iter().map(|&i| f.projection().as_ref().map_or(Some(i), |p| p.get(i).copied())).collect();
        at.and_then(|at| values(f.input(), &at))
    } else if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
        let (_, at) = build_join_schema(&j.left().schema(), &j.right().schema(), j.join_type());
        let sides: Option<Vec<_>> = columns.iter().map(|&i| j.projection.as_ref().map_or(Some(i), |p| p.get(i).copied()).and_then(|i| at.get(i))).collect();
        sides.and_then(|sides| {
            let of = |side: JoinSide| sides.iter().filter(|c| c.side == side).map(|c| c.index).collect::<Vec<_>>();
            let (left, right) = (of(JoinSide::Left), of(JoinSide::Right));
            if left.len() + right.len() < sides.len() {
                return None; // (a mark)
            }
            [(j.left(), left), (j.right(), right)].iter().filter(|(_, c)| !c.is_empty()).try_fold(1usize, |n, (side, c)| Some(n.saturating_mul(values(side, c)?)))
        })
    } else {
        // (an operator that passes its one input's columns on as they are: an exchange, a coalesce, a share)
        let names = |p: &Arc<dyn ExecutionPlan>| p.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        match plan.children()[..] {
            [child] if names(child) == names(plan) => values(child, columns),
            _ => None,
        }
    };
    here.into_iter().chain([below]).flatten().min()
}

/// The rows of the tables `plan` reads (its shares' and whole tables', before their filters: `ShareExec`).
fn tables_rows(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    plan.downcast_ref::<ShareExec>().map_or_else(|| plan.children().into_iter().map(tables_rows).sum(), |s| s.rows)
}

/// A shuffled job's session's switch for joins' filters (`enable_join_dynamic_filter_pushdown`), which its planning turns
/// off: planned whole, a join's filter would reach a scan of an earlier step, whose rows it never sees. Its steps turn it
/// back as the session had it, each for its own joins and scans (`filtered`, `stage_ctx`). TPC-DS q37 at SF10, 12-01: one
/// node read 38 of inventory's 180 row groups, the item and date joins' filters pruning the rest; spread, every member
/// read all of its share.
struct StepFilters(bool);

/// Probe step `step`'s filter made the merged build keys `keys`, and complete (None: every row passes).
fn give(job: &Job, step: usize, keys: Option<&crate::join_filters::Sent>) -> Result<()> {
    let Some(filter) = job.probes.get(&step) else { return Ok(()) };
    if let (Some(sent), Partitioning::Hash(probe, _)) = (keys, job.exchanges[step].plan.output_partitioning()) {
        let (schema, options) = (job.exchanges[step].plan.schema(), job.ctx.state().config_options().clone());
        let types = probe.iter().map(|e| e.data_type(&schema)).collect::<datafusion::error::Result<Vec<_>>>()?;
        if let Some(mut keys) = crate::join_filters::Keys::from_sent(sent, &types, options.optimizer.hash_join_inlist_pushdown_max_size)? {
            filter.update(keys.filter(probe, &schema, options.optimizer.hash_join_inlist_pushdown_max_distinct_values)?)?;
        }
    }
    filter.mark_complete();
    Ok(())
}

/// `POST /cluster/shuffle/filter`: a join's build keys, merged over every member (`keys`), for probe step `step` of shuffle
/// `id`, whose steps run at once (step 11.8b): given to this node's jobs of it, its own and any it stands in for (`give`).
/// A job not open here yet gets none: its probe step then lets every row pass, as one that ran before them.
pub fn told(lake: &Lake, id: &str, step: usize, keys: Option<&crate::join_filters::Sent>) -> Result<()> {
    let jobs: Vec<Arc<Job>> = held(lake, |held| held.jobs.iter().filter(|(key, _)| shuffle_of(key) == id).map(|(_, j)| j.clone()).collect())?;
    jobs.iter().try_for_each(|job| give(job, step, keys))
}

/// Tell every member that runs probe step `step` of `job` its join's merged build keys (`told`; None: there are none, and
/// its probe reads unfiltered), each host once: the coordinator's own job here directly. A member that can't be told
/// runs its step unfiltered, which is still right (one that waits, once `KEYS_WAITED` has passed).
async fn tell(co: &Coordinator<'_>, hosts: &Hosts, step: usize, keys: Option<&crate::join_filters::Sent>) {
    let (lake, here) = (co.lake, co.nodes[co.mine].as_str());
    let id = shuffle_of(&co.job.id).to_string();
    let mut to: Vec<&String> = (0..co.nodes.len()).map(|i| hosts.on(co.nodes, i)).collect();
    (to.sort(), to.dedup());
    let calls = to.into_iter().map(|host| {
        let id = id.clone();
        async move {
            let out = match host == here {
                true => told(lake, &id, step, keys),
                false => ask::<_, ()>(&lake.node, host, &format!("shuffle/filter?id={id}&step={step}"), &keys).await,
            };
            if let Err(e) = out {
                eprintln!("shuffle: {host} was not told step {step}'s join filter: {e:#}");
            }
        }
    });
    futures::future::join_all(calls).await;
}

/// What `step` runs once its job is open here: the subqueries its exchanges allow, then its stage.
async fn exchange_step(lake: &Lake, job: &Arc<Job>, sh: &Shuffle, analyze: bool) -> Result<(String, Vec<Spill>)> {
    // The subqueries whose exchanges are done are answered first, here as on every node: each once, by the first step
    // that may (a streamed job's run at once), the others waiting for its answer.
    for q in job.subqueries.iter().filter(|q| sh.step >= q.from) {
        q.answered.get_or_try_init(|| async {
            if q.results.get(q.index).is_none() {
                let plan = received(job, &lake.node, sh, &q.plan).await?;
                q.results.set(q.index, scalar(plan, job.ctx.task_ctx()).await?)?;
            }
            anyhow::Ok(())
        }).await?;
    }
    let last = sh.step == job.exchanges.len();
    let top = received(job, &lake.node, sh, &job.top(sh.step)).await?;
    let top = filtered(job, sh, top)?;
    // A second try's pieces take names of their own: a first try still finishing on this node must not
    // write over them (the step's number with an `r` after it).
    let tag = format!("{}{}", sh.step, sh.tried());
    if let (true, Some(w)) = (last, &sh.write) {
        // (a write's last step: its rows into the table's folder, what it wrote on its reply's second line, `written`)
        let wrote = write_last(lake, job, &top, w).await?;
        maybe_crash("after_shuffle_write", &job.node); // (a member gone with its files written, not recorded: the sim's)
        fails_once(sh, "PONDRA_DEBUG_FAIL_STEP")?;
        job.done.store(true, std::sync::atomic::Ordering::Relaxed);
        loads_go(job);
        return Ok((with_shown(format!("{}\n{}", job.shape, serde_json::to_string(&wrote)?), analyze, &top)?, vec![]));
    }
    if last {
        let out = drain(&top, stage_ctx(&job.ctx), &job.id, &format!("out-{tag}"), &job.node).await?;
        fails_once(sh, "PONDRA_DEBUG_FAIL_STEP")?;
        job.done.store(true, std::sync::atomic::Ordering::Relaxed); // (the sweep frees its scratch shortly)
        loads_go(job);
        return Ok((with_shown(job.shape.clone(), analyze, &top)?, out));
    }
    // Split by the exchange's hash (the same on every node): a bucket per node and partition. A
    // bucket past 64 MB, or the biggest when the node's memory refuses more, goes to this node's disk as it is filled,
    // so a shuffle isn't bounded by memory (`spill::Buckets`).
    let x = &job.exchanges[sh.step];
    let mut keys: Option<crate::join_filters::Sent> = None;
    let made = match x.plan.output_partitioning().clone() {
        // (a copy every node has whole, a union's branch beside spread ones: the first member alone works it out and keeps its
        // rows. The others leave it be: what it would read of the steps below stays where they put it, kept until the job
        // ends, as every piece is, and nothing waits for it to be read. Every member drained it until the 12-07 audit's L5)
        _ if x.own && x.whole => {
            let mut made = vec![vec![]; sh.nodes.len()];
            if sh.me == 0 {
                made[0] = drain(&top, stage_ctx(&job.ctx), &job.id, &format!("{tag}-own"), &job.node).await?;
            }
            made
        }
        _ if x.whole => vec![drain(&top, stage_ctx(&job.ctx), &job.id, &format!("{tag}-all"), &job.node).await?; sh.nodes.len()], // (every node, every partition)
        Partitioning::Hash(exprs, parts) => {
            // (a join's build side: what it hashes is summed up for its probe side's filter, step 11.8)
            let summed = job.filters.iter().any(|f| f.build == sh.step).then(|| {
                let types = exprs.iter().map(|e| e.data_type(&top.schema())).collect::<datafusion::error::Result<Vec<_>>>();
                types.map(|t| (t, job.ctx.state().config_options().optimizer.hash_join_inlist_pushdown_max_size))
            }).transpose()?;
            let placed = sh.placed.as_deref().map(|of| Placed::of(of, &sh.nodes)).transpose()?;
            let (made, summary) = scatter(&top, stage_ctx(&job.ctx), &job.id, &tag, exprs, sh.nodes.len(), parts, x.own.then_some(sh.me), summed, &job.node, placed.as_ref()).await?;
            keys = summary.map(|mut k| k.sent()).transpose()?.flatten();
            made
        }
        _ => {
            // An all-gather (`everywhere`): every node is sent all of what this one has.
            let mut all = Spill::new(crate::spill::dir(&job.id, &job.node)?, format!("{tag}-gathered"), &job.node.metrics);
            for part in drain(&top, stage_ctx(&job.ctx), &job.id, &format!("{tag}-all"), &job.node).await? {
                all.absorb(part)?;
            }
            vec![vec![all]; sh.nodes.len()]
        }
    };
    let sent: Vec<Vec<u64>> = made.iter().map(|to| to.iter().map(|s| s.bytes()).collect()).collect();
    fails_once(sh, "PONDRA_DEBUG_FAIL_STEP")?;
    job.pieces.put(job, sh, made).await?;
    job.steps.send_modify(|s| _ = s.put.insert(sh.step, Ok(()))); // (a streamed take waiting for them sends them now: `pieces::kept_when`)
    maybe_crash("after_shuffle_put", &job.node); // (a member gone mid-job, its first pieces kept: the sim's kill test)
    if sh.step == 1 {
        maybe_crash("after_shuffle_step_1_put", &job.node); // (…or its second step's: its first step's pieces are gone with it, and its stand-in makes them again)
    }
    fails_once(sh, "PONDRA_DEBUG_FAIL_STEP_AFTER")?;
    Ok((with_shown(format!("{}\n{}\n{}", job.shape, serde_json::to_string(&sent)?, serde_json::to_string(&keys)?), analyze, &top)?, vec![]))
}

/// A shuffled `INSERT`'s last step on this member (`Shuffle::write`): `top`'s rows, each of its partitions as it comes,
/// written into the table's folder as a share of a split INSERT is (`insert_share`, `write::write_rows`: its casts,
/// defaults, rules and row ids): its columns and files, for its coordinator to record with every member's in one commit.
/// A hash exchange's partition below it holds each of its keys whole, so a GROUP BY's group is in one partition and one
/// file (B1c).
async fn write_last(lake: &Lake, job: &Job, top: &Arc<dyn ExecutionPlan>, w: &Write) -> Result<crate::write::Written> {
    let ctx = SessionContext::new_with_state(job.ctx.state());
    crate::write::in_order(&ctx); // (each of `top`'s partitions written as it comes, not dealt out again)
    let task = stage_ctx(&job.ctx);
    let parts = (0..top.output_partitioning().partition_count()).map(|p| Arc::new(Made { plan: top.clone(), p, task: task.clone(), schema: top.schema() }) as Arc<dyn datafusion::physical_plan::streaming::PartitionStream>).collect();
    let rows = datafusion::catalog::streaming::StreamingTable::try_new(top.schema(), parts)?;
    let df = ctx.read_table(Arc::new(rows))?;
    let df = datafusion::prelude::DataFrame::new(crate::engine::state_of(&ctx), df.into_parts().1); // (its `now()` the statement's: a column's DEFAULT now())
    crate::write::write_rows(lake, &ctx, &w.table, df, w.stamp).await
}

/// Partition `p` of a stage's plan, run as the step runs it (`stage_ctx`): what a write's last step reads (`write_last`).
struct Made {
    plan: Arc<dyn ExecutionPlan>,
    p: usize,
    task: Arc<datafusion::execution::TaskContext>,
    schema: datafusion::arrow::datatypes::SchemaRef,
}

impl std::fmt::Debug for Made {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "Made({})", self.p) }
}

impl datafusion::physical_plan::streaming::PartitionStream for Made {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef { &self.schema }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::execution::SendableRecordBatchStream {
        match self.plan.execute(self.p, self.task.clone()) {
            Ok(rows) => rows,
            Err(e) => Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::once(async move { Err(e) }))),
        }
    }
}

/// `top` with the exchanges right below it replaced by what they bring this node: every node's
/// buckets for it, each read a piece at a time as it comes in (they are on disk past 64 MB), so the
/// operators above start on the first piece — an `own` exchange's are this node's alone. Read in on
/// tasks of `here`, the node serving the step (`pieces::Pieces::take`).
async fn received(job: &Arc<Job>, here: &Arc<NodeState>, sh: &Shuffle, top: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let mut inputs = vec![];
    collect_inputs(top, &job.exchanges, &mut inputs);
    let (mut replaced, waits) = (vec![], crate::spill::Waits::new(&job.node.metrics));
    for x in inputs {
        let k = job.exchanges.iter().position(|e| Arc::ptr_eq(&e.plan, &x)).context("an unknown exchange")?;
        let tried = (k, sh.tried());
        if let Some(input) = job.shared.contains(&k).then(|| job.taken.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&tried).cloned()).flatten() {
            replaced.push((x.clone(), input)); // (taken already, for another use of a held copy: `Job::taken`)
            continue;
        }
        let (own, n, members) = (job.exchanges[k].own, x.output_partitioning().partition_count(), sh.nodes.len());
        // (member `i`'s pieces for `to`, from every place they lie: `Shuffle::sources`, each with its member)
        let take = |i: usize, to: usize, part: Option<usize>| -> Result<Vec<(usize, Vec<Fill>)>> {
            sh.sources(i, k).into_iter().map(|from| Ok((from.member, job.pieces.take(job, here, sh, &from, k, to, part, n)?))).collect()
        };
        // Each sender's bucket for this node. But a join gone broadcast after all (`skew::adapt`, step 11.7): on the side
        // that stays, this node's own buckets for every node, so it joins every row it hashed itself and none moves; on
        // the side that goes, every sender's buckets for every node. A key hashes to one (node, partition) bucket, so
        // partition q here meets every row of the side that goes that a row of its own in q can match, and every row
        // that stays is on one node only.
        // (each with its sender, for the exchange's counts: `ExchangeExec`)
        let (from, kind): (Vec<(usize, Vec<Fill>)>, &'static str) = match sh.broadcasts.iter().find(|w| w.stays == k || w.goes == k) {
            Some(w) => {
                let senders = if w.stays == k { sh.me..sh.me + 1 } else { 0..members };
                let from = senders.flat_map(|i| (0..members).map(move |to| (i, to))).map(|(i, to)| take(i, to, None)).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
                (from, if w.stays == k { "broadcast after all, stays" } else { "broadcast after all, goes" })
            }
            None => ((0..members).filter(|i| !own || *i == sh.me).map(|i| take(i, sh.me, None)).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect(), if own { "own" } else { "hash" }),
        };
        let mut parts: Vec<Vec<(usize, Fill)>> = (0..n).map(|q| from.iter().map(|(i, f)| (*i, f[q].clone())).collect()).collect();
        // A hot partition shared out (`skew.rs`): on its split side, each node keeps the share it
        // hashed there itself; on the other, every node gets all of it — in its own partition of
        // the same number, beside its own keys (a join only ever pairs equal keys).
        for sp in sh.splits.iter().filter(|sp| sp.exchange == k || sp.with == k) {
            let q = sp.part;
            let more: Vec<(usize, Fill)> = match (sp.exchange == k, sp.node == sh.me) {
                (true, true) => {
                    parts[q] = from.iter().filter(|(i, _)| *i == sh.me).filter_map(|(i, f)| Some((*i, f.get(q)?.clone()))).collect(); // (only my share, wherever it lies)
                    continue;
                }
                (true, false) => take(sh.me, sp.node, Some(q))?.into_iter().flat_map(|(i, fills)| fills.into_iter().map(move |f| (i, f))).collect(),
                (false, true) => continue,
                (false, false) => (0..sh.nodes.len()).map(|i| take(i, sp.node, Some(q))).collect::<Result<Vec<_>>>()?.into_iter().flatten().flat_map(|(i, fills)| fills.into_iter().map(move |f| (i, f))).collect(),
            };
            parts[q].extend(more);
        }
        let kind = if sh.splits.iter().any(|sp| sp.exchange == k || sp.with == k) { "hash, a hot partition shared out" } else { kind };
        let input = ExchangeExec::new(&x, k, kind, parts, &waits);
        if job.shared.contains(&k) {
            job.taken.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(tried, input.clone());
        }
        replaced.push((x.clone(), input));
    }
    let top = crate::optimize::execs_down(top.clone(), &mut |p| match replaced.iter().find(|(x, _)| Arc::ptr_eq(x, &p)) {
        Some((_, input)) => Ok(Transformed::yes(input.clone())),
        None => Ok(Transformed::no(p)),
    })?.data;
    // A second try runs fresh operators: a plan runs once (DataFusion's scan hands out its files from a
    // queue its first run empties; a round-robin repartition hands out its channels once). Only a second
    // try: a reset join drops its dynamic filter, which a first try's scans still prune by. A live member's
    // step run again after a member is gone (`run`, step 11.5) is such a try too: its scans keep the first
    // try's dynamic filters, which hold only because the rerun reads the same rows (the live members' kept
    // pieces, and the gone member's replayed by its stand-in from the same slice, or by its shares, each from its own
    // cut of the same rows: `Shuffle::sources`). A stand-in plans its part afresh (`Shuffle::key`), so it needs no reset.
    Ok(match sh.again {
        true => reset_plan_states(top)?,
        false => top,
    })
}

/// Every partition of `plan` run and split by the exchange's hash into a bucket per node and
/// partition — as it runs, so a step's output is bounded by this node's disk, not by its memory: each run's buckets
/// hold in memory only what the node's memory lets them (`spill::Buckets`), however many they are.
/// Hashing into `nodes × parts` buckets does both splits at once: bucket `i` goes to node
/// `i / parts` and lands in partition `i % parts`, which is the partition DataFusion itself would
/// put the row in (`hash % parts`), so a receiving node needs no second pass and the operators
/// above it find each key where they expect it. The partitions run at once, each filling buckets
/// of its own; they are joined at the end in partition order, so a bucket's rows are always in
/// the same order. A placed shuffle's (`Shuffle::placed`) node is its key's owner instead, its partition the same.
async fn scatter(plan: &Arc<dyn ExecutionPlan>, ctx: Arc<datafusion::execution::TaskContext>, job: &str, tag: &str, exprs: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>, nodes: usize, parts: usize, only: Option<usize>, summed: Option<(Vec<datafusion::arrow::datatypes::DataType>, usize)>, here: &NodeState, placed: Option<&Placed>) -> Result<(Vec<Vec<Spill>>, Option<crate::join_filters::Keys>)> {
    use datafusion::physical_plan::repartition::BatchPartitioner;
    let (dir, n, metrics) = (crate::spill::dir(job, here)?, nodes * parts, &here.metrics);
    let runs = (0..plan.output_partitioning().partition_count()).map(|p| {
        let (plan, ctx, dir, exprs, tag, summed) = (plan.clone(), ctx.clone(), dir.clone(), exprs.clone(), tag.to_string(), summed.clone());
        async move {
            let mut into = crate::spill::Buckets::new((0..n).map(|i| Spill::new(dir.clone(), format!("{tag}-{i}-p{p}"), metrics)).collect(), format!("shuffle buckets {tag}-p{p}"), ctx.memory_pool());
            let (mut keys, by) = (summed.map(|(types, cap)| crate::join_filters::Keys::new(&types, cap).map(|k| k.with_members(nodes))).transpose()?, exprs.clone());
            let (mut split, mut rows) = (placed.is_none().then(|| BatchPartitioner::try_new(Partitioning::Hash(exprs, n), Default::default(), p, 1)).transpose()?, plan.execute(p, ctx)?);
            while let Some(b) = futures::StreamExt::next(&mut rows).await {
                let (mut wrote, b) = (Ok(()), b?);
                let columns = (keys.is_some() || placed.is_some()).then(|| by.iter().map(|e| e.evaluate(&b)?.into_array(b.num_rows())).collect::<datafusion::error::Result<Vec<_>>>()).transpose()?;
                if let (Some(keys), Some(columns)) = (keys.as_mut(), &columns) {
                    keys.add(columns)?;
                }
                let mut put = |i: usize, b: RecordBatch| {
                    if only.is_none_or(|me| i / parts == me) && wrote.is_ok() {
                        wrote = into.push(i, b); // (after a refusal nothing more is written, and the refusal is kept as it was: its SQLSTATE too)
                    }
                };
                match (split.as_mut(), placed, columns) {
                    (Some(split), ..) => split.partition(b, |i, b| {
                        put(i, b);
                        Ok(())
                    })?,
                    (None, Some(placed), Some(columns)) => placed.buckets(&b, &columns, parts)?.into_iter().for_each(|(i, b)| put(i, b)),
                    _ => unreachable!("a placed shuffle's keys are worked out"),
                }
                wrote?;
            }
            Ok::<_, anyhow::Error>((into.into_inner(), keys))
        }
    });
    let (mut out, mut summary): (Vec<Spill>, Option<crate::join_filters::Keys>) = ((0..n).map(|i| Spill::new(dir.clone(), format!("{tag}-{i}"), metrics)).collect(), None);
    for (made, keys) in futures::future::try_join_all(runs).await? {
        for (i, s) in made.into_iter().enumerate() {
            out[i].absorb(s)?;
        }
        summary = match (summary, keys) {
            (Some(mut all), Some(more)) => {
                all.merge(more)?;
                Some(all)
            }
            (all, more) => all.or(more),
        };
    }
    let mut by_node: Vec<Vec<Spill>> = vec![vec![]; nodes];
    for (i, s) in out.into_iter().enumerate() {
        by_node[i / parts].push(s);
    }
    if only.is_none() {
        skew(&by_node, metrics);
    }
    Ok((by_node, summary))
}

/// How uneven the buckets came out: the biggest against the average (1 = even). Rows are dealt by
/// the hash of their key, so a key that holds a lot of the table leaves one node with most of the
/// work — the query still answers (a bucket is bounded by disk, not memory), just not in parallel.
/// `pondra_shuffle_skew` is where that shows, and `GROUP BY` mostly avoids it: every node
/// aggregates its own rows before the exchange, so a hot key crosses as one row per node.
fn skew(buckets: &[Vec<Spill>], metrics: &crate::metrics::Metrics) {
    let sizes: Vec<u64> = buckets.iter().map(|b| b.iter().map(|s| s.bytes()).sum()).collect();
    let total: u64 = sizes.iter().sum();
    let (Some(&worst), true) = (sizes.iter().max(), total > 0) else { return };
    let ratio = worst as f64 * sizes.len() as f64 / total as f64;
    metrics.skew.fetch_max((ratio * 100.0) as u64, std::sync::atomic::Ordering::Relaxed);
}

/// A placed shuffle's routing (`Shuffle::placed`): its job's key ranges over the shuffle's members, and where each of the
/// ranges' members stands among them.
struct Placed {
    ranges: crate::place::Ranges,
    at: Vec<usize>,
    nodes: usize,
}

impl Placed {
    fn of(job: &str, nodes: &[String]) -> Result<Placed> {
        let ranges = crate::place::Ranges::of(job, nodes)?;
        let at = ranges.members().iter().map(|m| nodes.iter().position(|n| n == m).expect("one of the nodes")).collect();
        Ok(Placed { ranges, at, nodes: nodes.len() })
    }

    /// `b`'s rows by bucket, `keys` its key columns: bucket `node × parts + partition`, as `scatter` numbers them, the node
    /// the key's owner and the partition the key's hash modulo `parts`, where DataFusion's own repartition puts it.
    fn buckets(&self, b: &RecordBatch, keys: &[datafusion::arrow::array::ArrayRef], parts: usize) -> Result<Vec<(usize, RecordBatch)>> {
        let mut rows: Vec<Vec<u32>> = vec![vec![]; self.nodes * parts];
        for (row, h) in crate::place::hashes(keys)?.into_iter().enumerate() {
            rows[self.at[self.ranges.owner_of(h) as usize] * parts + (h % parts as u64) as usize].push(row as u32);
        }
        let take = |r: Vec<u32>| datafusion::arrow::compute::take_record_batch(b, &datafusion::arrow::array::UInt32Array::from(r));
        rows.into_iter().enumerate().filter(|(_, r)| !r.is_empty()).map(|(i, r)| Ok((i, take(r)?))).collect()
    }
}

/// The shuffles right below `p` (not below another one).
fn collect_inputs(p: &Arc<dyn ExecutionPlan>, exchanges: &[Exchange], out: &mut Vec<Arc<dyn ExecutionPlan>>) {
    for c in p.children() {
        match exchanges.iter().any(|x| Arc::ptr_eq(&x.plan, c)) {
            true => out.push(c.clone()),
            false => collect_inputs(c, exchanges, out),
        }
    }
}

/// `GET /cluster/shuffle`: the buckets this node keeps for another, one per partition, sent a
/// piece at a time (as `reply` sends a stage's). A streamed job's take (`wait`) can come before the step that makes
/// them has put them here, or before any step of the job has reached this node: it waits for them (`WAITED` at most),
/// and ends with an error if the step fails here or the job is given up on (`forget`).
pub async fn bucket(lake: &Lake, id: &str, exchange: usize, to: usize, part: Option<usize>, wait: bool) -> Result<(Vec<Spill>, Taken)> {
    let (kept, job) = match wait {
        true => {
            let waited = async {
                let job = opened(lake, id).await?;
                anyhow::Ok((pieces::kept_when(&job, exchange, to).await?, job))
            };
            tokio::time::timeout(WAITED, waited).await.map_err(|_| anyhow::anyhow!("shuffle {id}: step {exchange} didn't put its pieces here in {} s", WAITED.as_secs()))??
        }
        false => {
            let job = held(lake, |held| held.jobs.get(id).cloned())?.context("shuffle expired")?;
            (pieces::kept(&job, exchange, to)?, job)
        }
    };
    job.touch();
    Ok((pieces::one(kept, part), Taken(job))) // (what `pieces::Members` keeps)
}

/// A job whose pieces a member takes, or whose last step's rows its coordinator does (`answering`), held until they are sent:
/// its files stay till then (`Job::stale`).
pub struct Taken(Arc<Job>);

/// The job that step `s` of a shuffle ran in here, held while its answer is sent: the last step's rows may be on this disk.
pub fn answering(lake: &Lake, s: &Slice) -> Option<Taken> {
    let key = s.shuffle.as_ref()?.key();
    held(lake, |held| held.jobs.get(&key).cloned()).ok().flatten().map(Taken)
}

impl Drop for Taken {
    fn drop(&mut self) { self.0.touch() }
}

/// What an exchange brought this node, standing where the exchange was (step 11.2): one partition for each of the
/// exchange's own, each the senders' buckets for it in member order. It reports the exchange's partitioning, so what is
/// above it runs as planned, names its exchange and how its rows came (`kind`), and counts each sender's rows, bytes
/// (its own too, as `pondra_shuffle_received_bytes_total` counted them in when they were taken) and the time it waited
/// for them, which EXPLAIN ANALYZE shows as `rows_from_1`, `bytes_from_1` and `wait_from_1` (one name each: EXPLAIN
/// ANALYZE sums a metric's labels away).
struct ExchangeExec {
    props: Arc<datafusion::physical_plan::PlanProperties>,
    exchange: usize,
    kind: &'static str,
    parts: Vec<Vec<(usize, Fill)>>,
    schema: datafusion::arrow::datatypes::SchemaRef,
    waits: Arc<crate::spill::Waits>,
    metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
}

impl ExchangeExec {
    /// Exchange `k` (plan `x`) as this node reads it: `parts[partition]`, each sender's bucket for each of its partitions,
    /// in order, each read as it fills, its waits counted into `waits` too (the node's).
    fn new(x: &Arc<dyn ExecutionPlan>, k: usize, kind: &'static str, parts: Vec<Vec<(usize, Fill)>>, waits: &Arc<crate::spill::Waits>) -> Arc<dyn ExecutionPlan> {
        Arc::new(ExchangeExec { props: x.properties().clone(), exchange: k, kind, parts, schema: x.schema(), waits: waits.clone(), metrics: Default::default() })
    }
}

impl std::fmt::Debug for ExchangeExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { datafusion::physical_plan::DisplayAs::fmt_as(self, datafusion::physical_plan::DisplayFormatType::Default, f) }
}

impl datafusion::physical_plan::DisplayAs for ExchangeExec {
    fn fmt_as(&self, _: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let mut from: Vec<usize> = self.parts.iter().flatten().map(|(i, _)| *i).collect();
        (from.sort_unstable(), from.dedup());
        write!(f, "ExchangeExec: exchange={}, {}, from={from:?}, partitions={}", self.exchange, self.kind, self.parts.len())
    }
}

impl ExecutionPlan for ExchangeExec {
    fn name(&self) -> &str { "ExchangeExec" }
    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> { &self.props }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![] }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn datafusion::physical_plan::PhysicalExpr>) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion>) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> { Ok(self) }
    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> { Some(self.metrics.clone_inner()) }
    fn execute(&self, partition: usize, ctx: Arc<datafusion::execution::TaskContext>) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        use datafusion::physical_plan::metrics::MetricBuilder;
        let (m, all) = (|| MetricBuilder::new(&self.metrics), MetricBuilder::new(&self.metrics).output_rows(partition));
        let buckets = self.parts[partition].iter().map(|(i, fill)| {
            let counted = crate::spill::Counted { rows: m().counter(format!("rows_from_{i}"), partition), bytes: m().counter(format!("bytes_from_{i}"), partition), waited: m().subset_time(format!("wait_from_{i}"), partition), all: all.clone() };
            (fill.clone(), counted)
        });
        Ok(crate::spill::counted(buckets.collect(), self.schema.clone(), self.waits.clone()).execute(ctx))
    }
}

// ---------------------------------------------------------------- SQL

/// The tables of this lake a single query reads, by their names in it, through the stored views
/// it reads too (whose tables every node's share must stand for as well). The parse handed down
/// (`tree`), when there is one, gives the query's own tables; its text is parsed only without it.
pub(crate) async fn read(lake: &Lake, sql: &str, tree: Option<&crate::context::Parsed>) -> Result<Option<Vec<String>>> {
    let named = match tree.and_then(|p| (**p).as_ref().ok()) {
        Some(stmts) => tables_of(stmts),
        None => tables(sql),
    };
    let Some(named) = named else { return Ok(None) };
    let mut out = vec![];
    for (_, v) in views_read(lake, sql).await? {
        out.extend(tables(&v).unwrap_or_default());
    }
    let mut seen = std::collections::HashSet::new();
    Ok(Some(named.into_iter().chain(out).filter_map(|t| crate::ddl::local(lake, &t)).filter(|t| seen.insert(t.clone())).collect()))
}

/// The stored views a query reads, one in another too (`query::stored_views`), as the node's own, as `shared` reads them: their
/// names and texts, never their rows. `read` takes their tables from them, `offering` their calls.
async fn views_read(lake: &Lake, sql: &str) -> Result<Vec<(String, String)>> { crate::query::stored_views(lake, sql, false, &crate::auth::Principal::node().scope).await }

/// Every table a single query reads, anywhere in it — joins, subqueries, CTEs, unions — once
/// each, CTE names left out. None for anything that isn't one query. Whether the query can be
/// split is not decided here but from its plan (`spread`), operator by operator.
pub fn tables(sql: &str) -> Option<Vec<String>> {
    let stmts = crate::parsed::once(sql).ok()?;
    tables_of(&stmts)
}

/// `tables` of a parse: None unless it is one query.
fn tables_of(stmts: &[datafusion::sql::sqlparser::ast::Statement]) -> Option<Vec<String>> {
    use datafusion::sql::sqlparser::ast::Statement;
    let [Statement::Query(_)] = stmts else { return None };
    let tables = named(stmts);
    (!tables.is_empty()).then_some(tables)
}

/// Every relation `stmts` name, anywhere in them, once each, CTE names left out (an unquoted part lower-cased, as SQL
/// resolves it).
fn named(stmts: &[datafusion::sql::sqlparser::ast::Statement]) -> Vec<String> {
    use datafusion::sql::sqlparser::ast::*;
    use std::ops::ControlFlow;
    #[derive(Default)]
    struct Names {
        tables: Vec<String>,
        ctes: std::collections::HashSet<String>,
    }
    fn name(i: &Ident) -> String { if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() } } // (as SQL resolves it)
    impl Visitor for Names {
        type Break = ();
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
            self.ctes.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| name(&c.alias.name)));
            ControlFlow::Continue(())
        }
        fn pre_visit_relation(&mut self, r: &ObjectName) -> ControlFlow<()> {
            let parts: Option<Vec<String>> = r.0.iter().map(|p| p.as_ident().map(name)).collect();
            self.tables.extend(parts.map(|p| p.join(".")));
            ControlFlow::Continue(())
        }
    }
    let mut names = Names::default();
    for stmt in stmts {
        let _ = crate::walk::visit(stmt, &mut names);
    }
    let mut seen = std::collections::HashSet::new();
    names.tables.iter().filter(|t| !names.ctes.contains(*t) && seen.insert((*t).clone())).cloned().collect()
}

/// Every relation `sql`'s statements name (`named`): a query's, an INSERT's, an UPDATE's… None when it won't parse, or
/// when it names none and isn't only queries (a COPY, a CALL, EXECUTE TASK, OPTIMIZE: what those touch isn't in their
/// relations). A query that names none (`SELECT 1`) is `Some(vec![])`.
pub fn relations(sql: &str) -> Option<Vec<String>> {
    use datafusion::sql::sqlparser::ast::Statement;
    let parsed = crate::parsed::shared(sql); // (the statement's own parse, kept for its looks: `parsed.rs`)
    let stmts = parsed.as_ref().as_ref().ok()?;
    let queries = !stmts.is_empty() && stmts.iter().all(|s| matches!(s, Statement::Query(_)));
    let names = named(stmts);
    (!names.is_empty() || queries).then_some(names)
}

// ---------------------------------------------------------------- a node's share of a table

/// A node's share of a sliced table: its scan, with 2+ partitions (so aggregations plan as
/// partial + final everywhere), reporting the whole table's size, so every node plans its query
/// (join order, build sides) as for the whole table, whatever its share holds. `whole`
/// (`WholeExec`): a table every node reads in full, reporting its size from the catalog. The
/// query's filters above it go in, on every node, whatever its scan there takes of them (a share
/// sliced by ranges filters in a filter of its own, which takes them; a node's scan in memory
/// takes none; what isn't taken is filtered just above the scan), and it reports what they leave
/// of the whole table, as one node's filter above the table does (`filtered`): every node plans
/// alike from that.
#[derive(Debug)]
pub struct ShareExec {
    input: Arc<dyn ExecutionPlan>,
    table: String,
    stats: Arc<datafusion::common::Statistics>,
    rows: u64, // (the table's, before any filter: what a step's build keeps of what it reads, `worth_waiting`)
    whole: bool,
    range: Option<String>, // sliced by this column's ranges (`ranges.rs`)
    props: Arc<datafusion::physical_plan::PlanProperties>,
}

impl ShareExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, table: &str, rows: u64, range: Option<String>, columns: Option<Vec<datafusion::common::ColumnStatistics>>) -> datafusion::error::Result<ShareExec> {
        let input = match input.output_partitioning().partition_count() < 2 {
            true => datafusion::physical_plan::union::UnionExec::try_new(vec![input.clone(), Arc::new(datafusion::physical_plan::empty::EmptyExec::new(input.schema()))])?,
            false => input,
        };
        Ok(ShareExec { range, ..ShareExec::of(input, table, rows, false) }.with_columns(columns))
    }

    /// Each column's distinct values and range as given (the catalog's), when they are one a column.
    fn with_columns(mut self, columns: Option<Vec<datafusion::common::ColumnStatistics>>) -> ShareExec {
        if let Some(c) = columns.filter(|c| c.len() == self.input.schema().fields().len()) {
            let mut stats = self.stats.as_ref().clone();
            stats.column_statistics = c;
            self.stats = Arc::new(stats);
        }
        self
    }

    /// Its rows, and no size in bytes, as one node's scan of the files reports none (`scan::own`): the table's bytes are
    /// its files', every column of them compressed, and DataFusion picks a join's sides by bytes before rows. Members
    /// that weighed a whole table's bytes against a filtered projection's built TPC-H q13's orders, not its customers.
    fn of(input: Arc<dyn ExecutionPlan>, table: &str, rows: u64, whole: bool) -> ShareExec {
        let mut stats = datafusion::common::Statistics::new_unknown(&input.schema());
        stats.num_rows = datafusion::common::stats::Precision::Inexact(rows as usize);
        ShareExec { props: ShareExec::props(&input), input, table: table.into(), stats: Arc::new(stats), rows, whole, range: None }
    }

    /// The input's properties, but no orders or constant columns: what a node's files happen to
    /// hold (one partition's value, rows in order) must not make its plan differ from the others'.
    fn props(input: &Arc<dyn ExecutionPlan>) -> Arc<datafusion::physical_plan::PlanProperties> {
        Arc::new(input.properties().as_ref().clone().with_eq_properties(datafusion::physical_expr::EquivalenceProperties::new(input.schema())))
    }
}

/// A table every node of a distributed query reads in full (a small one, a keyed one), as the
/// coordinator saw it. Its rows come from the catalog, not from how this node happens to read it:
/// decoded in memory (`hot.rs`) or from Parquet, more of it in the log or less, the sizes differ,
/// DataFusion picks joins by size, and every node must plan alike. What is inside a whole read —
/// the joins of a keyed table's versions — is the node's own business (`shape`).
#[derive(Debug)]
struct WholeTable {
    inner: Arc<dyn datafusion::catalog::TableProvider>,
    name: String,
    rows: u64,
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for WholeTable {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef { self.inner.schema() }
    fn table_type(&self) -> datafusion::datasource::TableType { self.inner.table_type() }
    fn statistics(&self) -> Option<datafusion::common::Statistics> { self.inner.statistics() }
    fn supports_filters_pushdown(&self, f: &[&datafusion::logical_expr::Expr]) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(f)
    }
    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, filters: &[datafusion::logical_expr::Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let input = self.inner.scan(state, projection, filters, limit).await?;
        // (with each column's distinct values and range, as one node plans with them: without, a join with a table read
        // whole can't tell how many rows it keeps, and members build the side one node would probe — the whole customer
        // table on every member, TPC-DS q19 and q73)
        let columns = self.inner.statistics().map(|s| match projection {
            Some(p) => p.iter().filter_map(|&i| s.column_statistics.get(i).cloned()).collect(),
            None => s.column_statistics,
        });
        Ok(Arc::new(ShareExec::of(input, &self.name, self.rows, true).with_columns(columns)))
    }
}

impl datafusion::physical_plan::DisplayAs for ShareExec {
    fn fmt_as(&self, _: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}: table={}{}", self.name(), self.table, self.range.as_ref().map(|r| format!(", range={r}")).unwrap_or_default())
    }
}

impl ExecutionPlan for ShareExec {
    fn name(&self) -> &str { if self.whole { "WholeExec" } else { "ShareExec" } }
    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> { &self.props }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![&self.input] }
    fn maintains_input_order(&self) -> Vec<bool> { vec![false] } // (it reports none: `props`)
    fn benefits_from_input_partitioning(&self) -> Vec<bool> { vec![false] }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn datafusion::physical_plan::PhysicalExpr>) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion>) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ShareExec { props: ShareExec::props(&children[0]), input: children[0].clone(), table: self.table.clone(), stats: self.stats.clone(), rows: self.rows, whole: self.whole, range: self.range.clone() }))
    }
    fn execute(&self, partition: usize, ctx: Arc<datafusion::execution::TaskContext>) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> { self.input.execute(partition, ctx) }
    fn statistics_from_inputs(&self, _: &[Arc<datafusion::common::Statistics>], args: &datafusion::physical_plan::statistics::StatisticsArgs) -> datafusion::error::Result<Arc<datafusion::common::Statistics>> {
        Ok(match args.partition() {
            None => self.stats.clone(),
            Some(_) => Arc::new(datafusion::common::Statistics::new_unknown(&self.schema())),
        })
    }
    fn gather_filters_for_pushdown(&self, _: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase, parent_filters: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>, _: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<datafusion::physical_plan::filter_pushdown::FilterDescription> {
        datafusion::physical_plan::filter_pushdown::FilterDescription::from_children(parent_filters, &self.children())
    }
    fn handle_child_pushdown_result(&self, phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase, result: datafusion::physical_plan::filter_pushdown::ChildPushdownResult, _: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        use datafusion::physical_plan::filter_pushdown::{FilterPushdownPhase, FilterPushdownPropagation, PushedDown};
        // (a join's filter, learned as the query runs, comes down after: it is no estimate's, and its join goes on either way)
        if !matches!(phase, FilterPushdownPhase::Pre) || result.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(result));
        }
        let filters: Vec<_> = result.parent_filters.iter().map(|f| f.filter.clone()).collect();
        let left: Vec<_> = result.parent_filters.iter().filter(|f| !matches!(f.all(), PushedDown::Yes)).map(|f| f.filter.clone()).collect();
        let input = match left.is_empty() {
            true => self.input.clone(),
            false => Arc::new(datafusion::physical_plan::filter::FilterExec::try_new(datafusion::physical_expr::utils::conjunction(left), self.input.clone())?) as Arc<dyn ExecutionPlan>,
        };
        let stats = self.filtered(datafusion::physical_expr::utils::conjunction(filters.clone()))?;
        let share = ShareExec { stats, props: ShareExec::props(&input), input, table: self.table.clone(), rows: self.rows, whole: self.whole, range: self.range.clone() };
        Ok(FilterPushdownPropagation { filters: vec![PushedDown::Yes; filters.len()], updated_node: Some(Arc::new(share) as Arc<dyn ExecutionPlan>) })
    }
}

impl ShareExec {
    /// The size it reports, after `filter`, which came down through it from the query: as `FilterExec` works it out
    /// above the whole table on one node, from the whole table's size and columns.
    fn filtered(&self, filter: Arc<dyn datafusion::physical_plan::PhysicalExpr>) -> datafusion::error::Result<Arc<datafusion::common::Statistics>> {
        let filter = datafusion::physical_plan::filter::FilterExec::try_new(filter, self.input.clone())?;
        filter.statistics_from_inputs(&[self.stats.clone()], &datafusion::physical_plan::statistics::StatisticsArgs::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// By the program's own dial too: a member that stopped answering may have done what it was asked, and may do it yet; one that
    /// refused it hasn't.
    #[tokio::test(start_paused = true)]
    async fn a_member_that_stops_answering_is_unheard() {
        let here = NodeState::unhosted();
        let e = while_answers(&here, "http://127.0.0.1:1", std::future::pending::<Result<()>>()).await.unwrap_err();
        assert!(unheard(&here, &e.context("its share")));
        assert!(!unheard(&here, &anyhow::anyhow!("refused")));
    }

    /// 12-22 hunt D6: a kept shuffle job goes half a minute after its last step or take here, or an hour when it isn't done, and
    /// never while something here works with it: from its opening it was, so one that ran over ten minutes lost its pieces.
    #[test]
    fn a_kept_job_goes_once_it_is_left_alone() {
        let after = |secs| Duration::from_secs(secs);
        assert!(!left_alone(1, after(29), true) && left_alone(1, after(30), true), "done: the others have what they need");
        assert!(!left_alone(1, after(3599), false) && left_alone(1, after(3600), false), "not done: its coordinator is gone");
        assert!(!left_alone(2, after(9999), true) && !left_alone(2, after(9999), false), "a step or a take holds it");
    }
    use datafusion::prelude::SessionConfig;

    /// A query that shuffles, for the tests that run a step of one by hand.
    const GROUPED: &str = "SELECT k % 7 AS g, count(*) AS n FROM t GROUP BY k % 7";

    /// A placed shuffle (`Shuffle::placed`, step 11 J8) sends each row to the member that owns its key in the job's key
    /// ranges, whatever order its coordinator lists the members in, and into the partition there that DataFusion's own
    /// repartition puts it in: what an unplaced one does by the hash's modulo, the operators above it find as they would.
    #[tokio::test]
    async fn a_placed_shuffle_sends_each_key_to_its_owner() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::repartition::BatchPartitioner;
        let node = NodeState::unhosted();
        let nodes: Vec<String> = ["c:1", "a:1", "b:1"].map(String::from).to_vec();
        let rows = RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from_iter((0..6000).map(|i| (i % 101 != 0).then_some(i)))) as ArrayRef),
            ("s", Arc::new(StringArray::from_iter_values((0..6000).map(|i| format!("row {i}")))) as ArrayRef),
        ])?;
        let plan = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&[vec![rows.slice(0, 2500)], vec![rows.slice(2500, 3500)]], rows.schema(), None)?;
        let keys: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>> = vec![Arc::new(Column::new("k", 0))];
        let job = format!("placed-{}", uuid::Uuid::new_v4().simple());
        let (by_node, _) = scatter(&(plan as Arc<dyn ExecutionPlan>), SessionContext::new().task_ctx(), &job, "x0", keys.clone(), 3, 2, None, None, &node, Some(&Placed::of("v_orders", &nodes)?)).await?;
        let ranges = crate::place::Ranges::of("v_orders", &nodes)?;
        let read = |bucket: Spill| async move {
            let mut frames = crate::spill::Frames::new(Box::pin(futures::StreamExt::map(bucket.framed(), |r| r.map(bytes::Bytes::from).map_err(anyhow::Error::from))));
            let mut got = vec![];
            while let Some(piece) = frames.next().await? {
                got.extend(crate::log::decode(&piece)?);
            }
            Ok::<_, anyhow::Error>(got)
        };
        let mut seen = vec![0; 3];
        for (at, buckets) in by_node.into_iter().enumerate() {
            assert_eq!(buckets.len(), 2);
            for (part, bucket) in buckets.into_iter().enumerate() {
                for b in read(bucket).await? {
                    let owners = ranges.owners(&b, &[0])?;
                    assert!(owners.iter().all(|o| ranges.members()[*o as usize] == nodes[at]), "a row sent to {} that {:?} owns", nodes[at], owners);
                    let mut there = BatchPartitioner::try_new(Partitioning::Hash(keys.clone(), 2), Default::default(), 0, 1)?;
                    there.partition(b.clone(), |p, _| {
                        assert_eq!(p, part, "a row in another partition than DataFusion's own repartition puts it in");
                        Ok(())
                    })?;
                    seen[at] += b.num_rows();
                }
            }
        }
        assert_eq!(seen.iter().sum::<usize>(), 6000, "every row once: {seen:?}");
        assert!(seen.iter().all(|n| (1500..2500).contains(n)), "each member about a third: {seen:?}");
        Ok(())
    }

    /// A spread write whose share failed, or whose shares wrote different columns, commits nothing: the files its other
    /// shares wrote are deleted, not left for the sweep a day later (12-02 audit L1). One that ends well keeps them all.
    #[tokio::test]
    async fn a_spread_write_that_fails_deletes_what_its_other_shares_wrote() -> Result<()> {
        use object_store::{path::Path, ObjectStoreExt};
        let dir = std::env::temp_dir().join(format!("pondra-shares-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, NodeState::unhosted()).await?;
        let put = async |path: &str| {
            lake.store.put(&Path::from(path), bytes::Bytes::from_static(b"PAR1").into()).await.unwrap();
            DataFile { path: path.into(), rows: 1, bytes: 4, ..Default::default() }
        };
        let there = async |paths: &[&str]| {
            let mut n = 0;
            for p in paths {
                n += lake.store.head(&Path::from(*p)).await.is_ok() as usize;
            }
            n
        };
        let settled = async |paths: &[&str], want: usize| {
            for _ in 0..200 {
                if there(paths).await == want {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        };
        let columns = |t: &str| vec![("i".to_string(), t.to_string())];
        let failed = ["t/a.parquet", "t/b.parquet"];
        let wrote = |columns: Vec<(String, String)>, files: Vec<DataFile>| crate::write::Written { columns, files, checked: Default::default(), of: None };
        let shares = vec![Ok(wrote(columns("Int64"), vec![put(failed[0]).await])), Err(anyhow::anyhow!("a node stopped")), Ok(wrote(columns("Int64"), vec![put(failed[1]).await]))];
        assert!(gathered(&lake, "t", shares).is_err_and(|e| e.to_string() == "a node stopped"), "the failed share's error");
        assert!(settled(&failed, 0).await, "the other shares' files are deleted: {} left", there(&failed).await);
        let unlike = ["t/c.parquet", "t/d.parquet"];
        let shares = vec![Ok(wrote(columns("Int64"), vec![put(unlike[0]).await])), Ok(wrote(columns("Utf8"), vec![put(unlike[1]).await]))];
        assert!(gathered(&lake, "t", shares).is_err_and(|e| e.to_string().contains("different columns")));
        assert!(settled(&unlike, 0).await, "shares that wrote different columns: none kept");
        let fine = ["t/e.parquet", "t/f.parquet"];
        let crate::write::Written { columns: cols, files, .. } = gathered(&lake, "t", vec![Ok(wrote(columns("Int64"), vec![put(fine[0]).await])), Ok(wrote(columns("Int64"), vec![put(fine[1]).await]))])?;
        assert_eq!((cols, files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>()), (columns("Int64"), fine.to_vec()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(there(&fine).await, 2, "a write that ends well keeps its files");
        std::fs::remove_dir_all(&dir).ok();
        Ok(())
    }

    /// A stage hands its rows on ungrouped only past DataFusion's 80% as many groups, a query on one node past 30%, and a
    /// share the user set stays theirs (11-03 audit M4).
    #[test]
    fn a_streamed_job_runs_its_steps_at_once_but_from_each_join_that_may_share_out() {
        let join = |sides: [usize; 2], step| crate::skew::Join { sides, split: vec![0, 1], step };
        let filter = |build, probe| crate::join_filters::Join { build, probe };
        // (step k reads `reads[k]`; the last reads every step)
        let chain = |n: usize| -> Vec<Vec<usize>> { (0..=n).map(|k| if k == n { (0..n).collect() } else { k.checked_sub(1).into_iter().collect() }).collect() };
        assert_eq!(segments(&chain(2), &[], &[]), vec![vec![0, 1, 2]], "no join: every step at once");
        let two = vec![vec![], vec![], vec![0, 1], vec![0, 1, 2]];
        assert_eq!(segments(&two, &[join([0, 1], 2)], &[]), vec![vec![0, 1], vec![2, 3]], "a join in step 2 waits for its sides, steps 0 and 1, which run at once");
        assert_eq!(segments(&chain(1), &[join([0, 0], 0)], &[]), vec![vec![0, 1]], "a join in step 0 has nothing below it to wait for");
        // TPC-DS q64's shape: two chains, each a scan (0, 3) and two joins on it (1 and 2, 4 and 5), then the last step
        // joins them. Each chain's joins wait for its own steps alone: the chains run side by side.
        let reads = vec![vec![], vec![0], vec![1], vec![], vec![3], vec![4], vec![0, 1, 2, 3, 4, 5]];
        let joins = [join([0, 0], 1), join([1, 1], 2), join([3, 3], 4), join([4, 4], 5), join([2, 5], 6)];
        assert_eq!(segments(&reads, &joins, &[]), vec![vec![0, 3], vec![1, 4], vec![2, 5], vec![6]]);
        // A probe side runs no earlier than its build side, which tells it its keys: here the build is a join's step.
        let reads = vec![vec![], vec![], vec![1], vec![0], vec![2, 3], vec![0, 1, 2, 3, 4]];
        assert_eq!(segments(&reads, &[join([1, 1], 2), join([2, 3], 4)], &[filter(2, 3)]), vec![vec![0, 1], vec![2, 3], vec![4, 5]]);
        assert_eq!(segments(&reads, &[join([1, 1], 2), join([2, 3], 4)], &[]), vec![vec![0, 1, 3], vec![2], vec![4, 5]], "without the filter it runs at once with the scans");
    }

    /// A join's side sent to every node (`collected`) no longer holds only its own range's rows: a column from it is not a
    /// range's key above that join, and a later join on it sends its other side too rather than meeting where the rows
    /// are (TPC-DS q64 at SF10, 12-01: 4 rows of 33). Sides that meet where they are stay a range's key.
    #[test]
    fn a_side_sent_to_every_node_is_no_range_key_above_its_join() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::physical_plan::{coalesce_partitions::CoalescePartitionsExec, empty::EmptyExec, expressions::Column, joins::{HashJoinExec, PartitionMode}};
        let share = |table: &str, columns: &[&str], range: &str| -> Arc<dyn ExecutionPlan> {
            let schema = Arc::new(Schema::new(columns.iter().map(|c| Field::new(*c, DataType::Int64, true)).collect::<Vec<_>>()));
            Arc::new(ShareExec::new(Arc::new(EmptyExec::new(schema).with_partitions(2)), table, 1000, Some(range.into()), None).unwrap())
        };
        // (DataFusion's join of a small left side: collected whole, the right side probing)
        let join = |left: Arc<dyn ExecutionPlan>, right: Arc<dyn ExecutionPlan>, l: &str, r: &str| -> Arc<dyn ExecutionPlan> {
            let on = vec![(Arc::new(Column::new_with_schema(l, &left.schema()).unwrap()) as _, Arc::new(Column::new_with_schema(r, &right.schema()).unwrap()) as _)];
            let left = Arc::new(CoalescePartitionsExec::new(left));
            Arc::new(HashJoinExec::try_new(left, right, on, None, &JoinType::Inner, None, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false).unwrap())
        };
        // Sales sliced by ticket's ranges, customers by their demographics key's: they meet on the customer, so the
        // customers are sent to every node…
        let sales = share("sales", &["ticket", "customer"], "ticket");
        let customer = share("customer", &["c_id", "c_cdemo"], "c_cdemo");
        let bought = join(customer.clone(), sales, "c_id", "customer");
        // …and the demographics, sliced by their key's ranges, can't meet the customers' key where the rows are.
        let demo = share("demo", &["cd_id"], "cd_id");
        let mut sent = vec![];
        assert_eq!(spread(&join(demo.clone(), bought, "cd_id", "c_cdemo"), &mut sent), Some(Spread::Ranged), "each node its own sales");
        assert_eq!(sent.len(), 2, "the customers and the demographics both sent to every node");
        // (the customers themselves meet the demographics where they are)
        let mut sent = vec![];
        assert_eq!(spread(&join(demo, customer, "cd_id", "c_cdemo"), &mut sent), Some(Spread::Ranged));
        assert!(sent.is_empty(), "met where they are");
    }

    /// A table sliced by `k`'s ranges: its groups stay where they are, unless they are of several sets, some without `k`.
    #[test]
    fn a_set_that_leaves_the_range_key_out_is_shuffled() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
        use datafusion::physical_plan::{empty::EmptyExec, expressions::{lit, Column}, repartition::RepartitionExec};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let col = |name: &str, i: usize| (Arc::new(Column::new(name, i)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>, name.to_string());
        let none = |name: &str| (lit(datafusion::common::ScalarValue::Int64(None)), name.to_string());
        let sent = |sets: Vec<Vec<bool>>| {
            let share = Arc::new(ShareExec::new(Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)), "p", 1000, Some("k".into()), None).unwrap());
            let by = PhysicalGroupBy::new(vec![col("k", 0), col("v", 1)], vec![none("k"), none("v")], sets.clone(), sets.len() > 1);
            let partial = Arc::new(AggregateExec::try_new(AggregateMode::Partial, by.clone(), vec![], vec![], share, schema.clone()).unwrap());
            let keys = partial.output_group_expr();
            let hashed = Arc::new(RepartitionExec::try_new(partial, Partitioning::Hash(keys, 2)).unwrap());
            let whole: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(AggregateMode::FinalPartitioned, by.as_final(), vec![], vec![], hashed, schema.clone()).unwrap());
            let mut sent = vec![];
            (spread(&whole, &mut sent), sent.len())
        };
        assert_eq!(sent(vec![vec![false, false]]), (Some(Spread::Ranged), 0), "(k, v): on k's node");
        assert_eq!(sent(vec![vec![false, true], vec![true, true]]), (Some(Spread::Keyed), 1), "ROLLUP (k): the total is on every node");
        assert_eq!(sent(vec![vec![false, true], vec![true, false]]), (Some(Spread::Keyed), 1), "(k) and (v)");
    }

    /// Each group's first row, over a table sliced by `k`'s ranges: where the rows are when `k` is among the group's columns.
    #[test]
    fn first_rows_stay_on_their_ranges_node() {
        use crate::first_rows::FirstRowsExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::{empty::EmptyExec, expressions::Column, repartition::RepartitionExec};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let col = |name: &str, i: usize| Arc::new(Column::new(name, i)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>;
        let sent = |by: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>| {
            let share = Arc::new(ShareExec::new(Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)), "p", 1000, Some("k".into()), None).unwrap());
            let some = Arc::new(FirstRowsExec::by(share, by.clone(), false));
            let hashed = Arc::new(RepartitionExec::try_new(some, Partitioning::Hash(by.clone(), 2)).unwrap());
            let whole: Arc<dyn ExecutionPlan> = Arc::new(FirstRowsExec::by(hashed, by, true));
            let mut sent = vec![];
            (spread(&whole, &mut sent), sent.len())
        };
        assert_eq!(sent(vec![col("k", 0), col("v", 1)]), (Some(Spread::Ranged), 0), "(k, v): on k's node");
        assert_eq!(sent(vec![col("v", 1)]), (Some(Spread::Keyed), 1), "(v): sent to v's node");
    }

    /// A job's kept buckets are a cache on the node's line (step 11.6): what they hold in memory is counted, and giving back
    /// writes the biggest to disk first, freeing as much as it wrote; a bucket read now keeps its rows, a bucket kept for
    /// every member at once counts and is written once, and every bucket reads back the same rows after.
    #[tokio::test]
    async fn kept_buckets_give_memory_back_by_writing_their_rows_to_disk() {
        use crate::ledger::Charged;
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use futures::TryStreamExt;
        let node = NodeState::unhosted();
        let job = format!("kept-{}", uuid::Uuid::new_v4().simple());
        let dir = crate::spill::dir(&job, &node).unwrap();
        let batch = |n: i64| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)]).unwrap();
        let bucket = |name: &str, n: i64| {
            let mut s = Spill::new(dir.clone(), name.into(), &node.metrics);
            s.push(batch(n)).unwrap();
            s
        };
        let kept = Kept { buckets: Default::default(), metrics: node.metrics.clone() };
        let (big, small, read) = (bucket("big", 4000), bucket("small", 100), bucket("read", 2000));
        let reader = read.clone(); // (a take copying it now)
        kept.lock().unwrap().insert((0, 0), vec![big, small]);
        kept.lock().unwrap().insert((0, 1), vec![read]);
        let held = kept.held();
        let sizes: Vec<usize> = kept.lock().unwrap().values().flatten().map(Spill::in_memory).collect();
        assert_eq!(held, sizes.iter().sum::<usize>());
        let biggest = kept.lock().unwrap()[&(0, 0)][0].in_memory();
        assert_eq!(kept.give_back(1), biggest, "the biggest bucket, whole");
        assert_eq!(kept.held(), held - biggest);
        assert_eq!(node.metrics.kept_written.load(std::sync::atomic::Ordering::Relaxed) as usize, biggest);
        let freed = kept.give_back(usize::MAX);
        let read_now = kept.lock().unwrap()[&(0, 1)][0].in_memory();
        assert_eq!(read_now, kept.held(), "the bucket read now keeps its rows: {freed} freed");
        assert!(kept.held() > 0);
        drop(reader);
        assert!(kept.give_back(usize::MAX) > 0 && kept.held() == 0, "read no more, it is written too");
        // (a whole exchange's bucket, kept once for every member: its rows count once, and are written once for all)
        let whole = bucket("whole", 3000);
        let once = whole.in_memory();
        kept.lock().unwrap().insert((1, 0), vec![whole.clone()]);
        kept.lock().unwrap().insert((1, 1), vec![whole]);
        assert_eq!(kept.held(), once, "a bucket's copies count once");
        assert_eq!(kept.give_back(1), once, "written once, for every copy");
        assert_eq!(kept.held(), 0);
        let written = std::fs::read_dir(&dir).unwrap().filter(|f| f.as_ref().unwrap().file_name().to_string_lossy().starts_with("whole-")).count();
        assert_eq!(written, 1, "one piece on disk, the copies' alike");
        let (ctx, waits) = (Arc::new(datafusion::execution::TaskContext::default()), crate::spill::Waits::new(&node.metrics));
        for (key, rows) in [((0, 0), vec![4000, 100]), ((0, 1), vec![2000]), ((1, 0), vec![3000]), ((1, 1), vec![3000])] {
            let bucket = kept.lock().unwrap()[&key].clone();
            for (s, n) in bucket.into_iter().zip(rows) {
                let back: Vec<RecordBatch> = crate::spill::streamed(vec![Fill::whole(s)], batch(0).schema(), waits.clone()).execute(ctx.clone()).try_collect().await.unwrap();
                assert_eq!(back.iter().map(RecordBatch::num_rows).sum::<usize>(), n as usize, "read back from disk whole");
            }
        }
        crate::spill::clear(&job, &node);
    }

    /// What an exchange brought this node (step 11.2): each sender's rows, bytes and wait under a name of its own, so
    /// EXPLAIN ANALYZE shows them apart. The other senders' bytes are what the node counted in
    /// (`pondra_shuffle_received_bytes_total`), and a bucket still filling counts the time its reader waited for it.
    #[tokio::test]
    async fn an_exchange_counts_what_each_sender_brought() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use std::sync::atomic::Ordering::Relaxed;
        let node = NodeState::unhosted();
        let job = format!("exchange-{}", uuid::Uuid::new_v4().simple());
        let dir = crate::spill::dir(&job, &node).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        let batch = |n: i64| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)]).unwrap();
        let piece = |n: i64| crate::log::encode_ipc(&[batch(n)]).unwrap();
        let filling = |name: &str, rows: &[i64]| {
            let (mut filler, fill) = crate::spill::Filler::new(dir.clone(), name.into(), &node.metrics);
            rows.iter().for_each(|n| filler.keep(&piece(*n)).unwrap());
            (filler, fill)
        };
        let mut own = Spill::new(dir.clone(), "own".into(), &node.metrics);
        own.push(batch(1)).unwrap();
        let ((a, one), (b, two), (late, three)) = (filling("a", &[2]), filling("b", &[3]), filling("c", &[4]));
        (a.end(), b.end());
        let parts = vec![vec![(0, Fill::whole(own)), (1, one), (2, two)], vec![(2, three)]]; // (this node is member 0)
        let x: Arc<dyn ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(batch(0).schema()).with_partitions(2));
        let exec = ExchangeExec::new(&x, 1, "hash", parts, &crate::spill::Waits::new(&node.metrics));
        assert_eq!(displayable(exec.as_ref()).one_line().to_string().trim(), "ExchangeExec: exchange=1, hash, from=[0, 1, 2], partitions=2");

        let five = piece(5);
        let ends = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let mut late = late;
            late.keep(&five).unwrap();
            late.end();
        });
        let rows = datafusion::physical_plan::collect(exec.clone(), Arc::new(datafusion::execution::TaskContext::default())).await.unwrap();
        ends.await.unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 15);
        let m = exec.metrics().unwrap().aggregate_by_name();
        let n = |name: &str| m.sum_by_name(name).map(|v| v.as_usize()).unwrap_or(0);
        assert_eq!([n("rows_from_0"), n("rows_from_1"), n("rows_from_2"), m.output_rows().unwrap_or(0)], [1, 2, 12, 15]);
        assert_eq!(n("bytes_from_1") + n("bytes_from_2"), node.metrics.received.load(Relaxed) as usize, "the others' bytes, as the node counted them in");
        assert!(n("bytes_from_0") > 0, "its own bucket's, as it holds them (a take counts those in too: `pieces::whole`)");
        assert!(n("wait_from_2") >= 40_000_000, "the late bucket's wait: {}ns", n("wait_from_2"));
        assert!(n("wait_from_1") < n("wait_from_2"));
        crate::spill::clear(&job, &node);
    }

    /// An outside Parquet file bigger than a split is dealt by byte ranges (step 11.9): three members' parts, each sent as
    /// the wire sends it and planned as a member plans its slice (`plan`), read each of its rows once between them, every
    /// part some; a file under the least split goes whole to one part.
    #[tokio::test]
    async fn an_outside_file_is_dealt_by_ranges_and_each_row_read_once() -> Result<()> {
        crate::ext::scope(true, dealt_by_ranges()).await // (a file of this machine: read as the program that started the node)
    }

    async fn dealt_by_ranges() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-dealt-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("t.parquet");
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![datafusion::arrow::datatypes::Field::new("id", datafusion::arrow::datatypes::DataType::Int64, true)]));
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(1000)).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(datafusion::arrow::array::Int64Array::from_iter_values(0..10_000))])?)?;
        w.close()?;
        let lake = Lake::open(&format!("memory://test-dealt-{}", uuid::Uuid::new_v4()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::rights::Scope::everything();
        let name = crate::ext_names::name(&crate::table_record::Spec { urls: vec![path.display().to_string()], format: "parquet".into(), options: Default::default() });
        let (sql, tables) = (format!("SELECT id FROM \"{name}\""), vec![name]); // (as the coordinator names a table of files)
        let ext = crate::ext::of(&lake, &tables, &scope).await?;
        let [(table, meta)] = &ext[..] else { bail!("one table of files: {tables:?}") };
        let bytes = meta.files[0].bytes;
        let dealt = |least| {
            let mut parts = vec![Part { table: table.clone(), ..Default::default() }; 3];
            deal_out(&mut parts, &mut vec![0; 3], splits("parquet", meta, 3, least).into_iter());
            parts
        };
        let whole = dealt(bytes + 1);
        assert_eq!(whole.iter().map(|p| (p.files.len(), p.splits.len())).collect::<Vec<_>>(), [(1, 0), (0, 0), (0, 0)], "under the least split: whole, to one part");
        let parts = dealt(1);
        assert!(parts.iter().all(|p| p.files.len() == 1 && p.splits.len() == 4), "twelve ranges, four a part, the file listed once in each");
        let mut all = vec![];
        for p in parts {
            let p: Part = serde_json::from_str(&serde_json::to_string(&p)?)?; // (as a member gets it)
            let s = Slice { parts: vec![p], partitions: 2, ..Slice::of(&lake, &sql, &tables, &ext, 0) };
            let (ctx, plan) = plan(&lake, &s, &scope).await?;
            let ids: Vec<i64> = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().expect("ids").values().to_vec()).collect();
            assert!(!ids.is_empty() && ids.len() < 10_000, "a part reads some of the file, not all: {}", ids.len());
            all.extend(ids);
        }
        all.sort_unstable();
        assert_eq!(all, (0..10_000).collect::<Vec<_>>(), "every row once over the three parts");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A join whose build side every node reads whole offers its keys to the scans of its probe side below an exchange,
    /// as its job opens (`whole_keys`): the scan prunes the row groups none of the keys fall in, and the join answers as
    /// before. Each step's own joins offer theirs only within the step, so the scan read all ten (TPC-DS q17's
    /// catalog_sales below its exchange, joined to three quarters of dates: 14.4 M rows read spread, 1.7 M on one node).
    /// A join used twice stays one plan in both uses.
    #[tokio::test]
    async fn a_whole_build_offers_its_keys_to_the_scans_below_an_exchange() -> Result<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
        use datafusion::physical_plan::repartition::RepartitionExec;
        let dir = std::env::temp_dir().join(format!("pondra-wholekeys-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let path = dir.join("f.parquet");
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(1000)).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..10_000))])?)?;
        w.close()?;
        let ctx = SessionContext::new();
        ctx.register_parquet("f", path.to_str().expect("a path"), Default::default()).await?;
        let scan = ctx.table("f").await?.create_physical_plan().await?;
        let dim = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![5, 6, 7]))])?;
        let dim: Arc<dyn ExecutionPlan> = Arc::new(ShareExec::of(datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&[vec![dim]], schema, None)?, "d", 3, true));
        let k = || Arc::new(Column::new("k", 0)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>;
        let moved: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(scan, Partitioning::Hash(vec![k()], 2))?);
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(dim, moved, vec![(k(), k())], None, &JoinType::Inner, None, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false)?);
        // (the join used twice, as a copy held for two uses is: it stays one node in both)
        let twice = datafusion::physical_plan::union::UnionExec::try_new(vec![join.clone(), join])?;
        let twice = whole_keys(&ctx, twice, &Default::default()).await?;
        let (offered, again) = (twice.children()[0].clone(), twice.children()[1].clone());
        assert!(Arc::ptr_eq(&offered, &again), "one plan in both uses");
        let rows: usize = datafusion::physical_plan::collect(offered.clone(), ctx.task_ctx()).await?.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 3, "the join answers as before");
        let shown = datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(offered.as_ref()).indent(true).to_string();
        let scan = shown.lines().find(|l| l.contains("f.parquet")).expect("the probe side's scan");
        assert!(scan.contains("DynamicFilter [ k@0 >= 5 AND k@0 <= 7"), "the build keys reach the scan below the exchange: {shown}");
        assert!(scan.contains("row_groups_pruned_statistics=10 total → 1 matched"), "and prune its row groups: {shown}");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A member asked for a step past its own plan's exchanges planned the query with fewer than its coordinator did (a
    /// copy it holds that each use runs there): it answers at once that the members planned the query apart, and puts
    /// that for the takes of the step's pieces, which end with it. It indexed past its exchanges and panicked, and the
    /// coordinator's own steps waited `WAITED` (600 s) for pieces it would never put (TPC-DS q47, GCP 12-06). The
    /// coordinator then runs the query on one node at once (`apart`), not again one step after another.
    #[tokio::test]
    async fn a_step_past_a_members_plan_says_apart_at_once_and_its_takes_end() -> Result<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let dir = std::env::temp_dir().join(format!("pondra-apart-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(dir.join("data/t"))?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let path = "data/t/a.parquet";
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, schema.clone(), None)?;
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))])?)?;
        w.close()?;
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]]}"#).await?;
        let file = DataFile { path: path.into(), rows: 1000, bytes: std::fs::metadata(dir.join(path))?.len(), ..Default::default() };
        let scope = crate::rights::Scope::everything();
        let id = uuid::Uuid::new_v4().to_string();
        let sh = Shuffle { id: id.clone(), nodes: vec!["a:1".into(), "b:1".into()], me: 1, step: 0, how: How::Partitioned, splits: vec![], broadcasts: vec![], filters: vec![], again: false, in_store: false, streamed: true, hosts: Hosts::default(), share: None, write: None, placed: None };
        let slice = |sh: &Shuffle| Slice { parts: vec![Part { table: "t".into(), files: vec![file.clone()], ..Default::default() }], shuffle: Some(sh.clone()), id: id.clone(), partitions: 2, ..Slice::of(&lake, GROUPED, &["t".to_string()], &[], lake.visible()) };
        let job = Job::open(&lake, &slice(&sh), &scope).await?.context("a job")?;
        let n = job.exchanges.len();
        assert!(n >= 1, "a grouping shuffles once at least");
        let past = Shuffle { step: n + 2, ..sh };
        let Err(e) = step(&lake, &slice(&past), &past, &scope).await else { panic!("a step past its exchanges answered") };
        assert!(apart(&e), "it says the members planned the query apart: {e:#}");
        let took = tokio::time::timeout(Duration::from_secs(5), pieces::kept_when(&job, n + 2, 0)).await.expect("a take of the step's pieces ends at once");
        assert!(took.is_err_and(|e| apart(&e)), "with the step's error");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A slice says its session's time zone, and only where there is one: what a member from before reads and writes is as it was.
    #[test]
    fn a_slice_carries_a_zone_only_where_its_session_has_one() {
        let mut s: Slice = serde_json::from_str(r#"{"sql": "SELECT 1", "parts": [], "shuffle": null}"#).unwrap();
        assert_eq!(s.zone, None, "one from before");
        assert!(!serde_json::to_string(&s).unwrap().contains("zone"), "UTC's is as it was");
        s.zone = Some("Asia/Karachi".into());
        let sent: Slice = serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        assert_eq!(sent.zone.as_deref(), Some("Asia/Karachi"));
    }

    /// A coordinator's own part of a spread query is planned from the statement's parse handed down with its slice
    /// (`Slice::tree`): no lookup of the text, no parse of it, and a tree of another text is refused under the
    /// checks. Sent to a member, the slice carries no tree, and it plans from its text.
    #[tokio::test]
    async fn a_coordinators_part_is_planned_from_the_parse_handed_down() -> Result<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let dir = std::env::temp_dir().join(format!("pondra-handed-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(dir.join("data/t"))?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let path = "data/t/a.parquet";
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, schema.clone(), None)?;
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))])?)?;
        w.close()?;
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]]}"#).await?;
        let file = DataFile { path: path.into(), rows: 1000, bytes: std::fs::metadata(dir.join(path))?.len(), ..Default::default() };
        let scope = crate::rights::Scope::everything();
        let sql = "SELECT count(*) AS n FROM t";
        let slice = |tree: Option<crate::context::Parsed>| Slice { parts: vec![Part { table: "t".into(), files: vec![file.clone()], ..Default::default() }], partitions: 2, tree, ..Slice::of(&lake, sql, &["t".to_string()], &[], lake.visible()) };
        // (the count a slice's plan gives, planned here)
        async fn count(lake: &Lake, s: &Slice, scope: &crate::rights::Scope) -> Result<i64> {
            let (ctx, plan) = plan(lake, s, scope).await?;
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
            Ok(batches[0].column(0).as_any().downcast_ref::<Int64Array>().expect("a count").value(0))
        }
        // 1. The text's own parse handed down: planned from it, the text never parsed or looked up here.
        let own = Arc::new(crate::parsed::generic(sql));
        let n = crate::context::scope(async {
            let n = count(&lake, &slice(Some(own.clone())), &scope).await?;
            assert!(crate::parsed::already(sql).is_none(), "the text was parsed or looked up by its text, not handed down");
            Ok::<_, anyhow::Error>(n)
        })
        .await?;
        assert_eq!(n, 1000);
        // 2. No tree: the text is parsed once, here, and its parse is left where it is looked up.
        let n = crate::context::scope(async {
            let n = count(&lake, &slice(None), &scope).await?;
            assert!(crate::parsed::already(sql).is_some(), "the text was not parsed once, here");
            Ok::<_, anyhow::Error>(n)
        })
        .await?;
        assert_eq!(n, 1000);
        // 3. Another query's tree: under the checks, refused; otherwise the plan comes from the tree.
        let other = slice(Some(Arc::new(crate::parsed::generic("SELECT count(*) + 1 AS n FROM t"))));
        match crate::parsed::checked() {
            false => assert_eq!(crate::context::scope(count(&lake, &other, &scope)).await?, 1001, "the plan comes from the tree, not the text"),
            true => {
                let e = crate::context::scope(count(&lake, &other, &scope)).await.expect_err("a tree held to another text is refused");
                assert!(format!("{e:#}").contains("one parse"), "{e:#}");
            }
        }
        // 4. As a member gets it: no tree, planned from its text.
        let sent: Slice = serde_json::from_str(&serde_json::to_string(&slice(Some(own.clone())))?)?;
        assert!(sent.tree.is_none(), "a tree is never sent");
        assert_eq!(crate::context::scope(count(&lake, &sent, &scope)).await?, 1000);
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A query's tables are read from the parse handed down with it, its text not parsed; a parse that failed, or none,
    /// falls back to the text.
    #[tokio::test]
    async fn a_querys_tables_are_read_from_the_parse_handed_down() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-read-{}", uuid::Uuid::new_v4().simple()));
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        let sql = "SELECT * FROM a";
        crate::context::scope(async {
            assert_eq!(read(&lake, sql, None).await?, Some(vec!["a".to_string()]));
            let other = Arc::new(crate::parsed::generic("SELECT * FROM b JOIN c ON true"));
            assert_eq!(read(&lake, sql, Some(&other)).await?, Some(vec!["b".to_string(), "c".to_string()]), "the tables came from the tree");
            let failed = Arc::new(crate::parsed::generic("SELECT * FROM"));
            assert!(failed.is_err(), "a text that doesn't parse");
            assert_eq!(read(&lake, sql, Some(&failed)).await?, Some(vec!["a".to_string()]), "a parse that failed: the text");
            Ok::<_, anyhow::Error>(())
        })
        .await?;
        let insert = crate::parsed::generic("INSERT INTO t SELECT * FROM u").expect("a parse");
        assert_eq!(tables_of(&insert), None, "not one query");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A member opens its part of a shuffle on its coordinator's early word (`open_early`), planned while the coordinator
    /// plans its own, and runs none of its steps: its first step finds that job open and runs it, planned once. A shuffle
    /// given up on before the word comes is not opened.
    #[tokio::test]
    async fn a_member_opens_its_part_early_and_its_first_step_finds_it_open() -> Result<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let dir = std::env::temp_dir().join(format!("pondra-early-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(dir.join("data/t"))?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let path = "data/t/a.parquet";
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, schema.clone(), None)?;
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))])?)?;
        w.close()?;
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]]}"#).await?;
        let file = DataFile { path: path.into(), rows: 1000, bytes: std::fs::metadata(dir.join(path))?.len(), ..Default::default() };
        let scope = crate::rights::Scope::everything();
        let shuffle = |id: String| Shuffle { id, nodes: vec!["a:1".into(), "b:1".into()], me: 1, step: 0, how: How::Partitioned, splits: vec![], broadcasts: vec![], filters: vec![], again: false, in_store: false, streamed: false, hosts: Hosts::default(), share: None, write: None, placed: None };
        let slice = |sh: &Shuffle| Slice { parts: vec![Part { table: "t".into(), files: vec![file.clone()], ..Default::default() }], shuffle: Some(sh.clone()), id: sh.id.clone(), partitions: 2, ..Slice::of(&lake, GROUPED, &["t".to_string()], &[], lake.visible()) };
        let sh = shuffle(uuid::Uuid::new_v4().to_string());
        open_early(&lake, &slice(&sh), &scope).await?;
        let early = held(&lake, |h| h.jobs.get(&sh.key()).cloned())?.context("its job opened early")?;
        assert!(early.steps.borrow().put.is_empty(), "no step of it ran");
        // (its steps come at once, as its coordinator chose once it had planned its own part)
        let first = Shuffle { streamed: true, ..sh.clone() };
        step(&lake, &slice(&first), &first, &scope).await?;
        let ran = held(&lake, |h| h.jobs.get(&sh.key()).cloned())?.context("still open")?;
        assert!(Arc::ptr_eq(&early, &ran), "its first step ran the job opened early");
        assert!(ran.steps.borrow().put.get(&0).is_some_and(Result::is_ok), "and put its pieces");
        let gone = shuffle(uuid::Uuid::new_v4().to_string());
        forget(&lake, &gone.id);
        assert!(open_early(&lake, &slice(&gone), &scope).await.is_err(), "a shuffle given up on says so");
        assert!(held(&lake, |h| h.jobs.get(&gone.key()).is_none())?, "and isn't opened");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// `ready` says why a query stays here before anything is planned, as EXPLAIN asks it (`Look::Explain`): the checks the
    /// run makes, in the run's order, and a query that may spread is `Ok`.
    #[tokio::test]
    async fn ready_says_why_a_query_stays_here_before_it_is_planned() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-e1-ready-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"]]}"#).await?;
        async fn ask(lake: &Lake, over: &Over, sql: &str) -> Result<Result<Ready, Why>> {
            let scope = crate::rights::Scope::everything();
            crate::context::scope(ready(lake, over, "a:1", sql, None, false, Look::Explain, &scope)).await
        }
        let two = Over { nodes: vec!["a:1".into(), "b:1".into()], live: 2, ..Over::here() };
        let sql = "SELECT count(*) FROM t";
        assert!(matches!(ask(&lake, &two, "EXPLAIN SELECT 1").await?, Err(Why::NotOneQuery)));
        match ask(&lake, &two, sql).await? {
            Err(Why::TooSmall { table, files, bytes }) => assert_eq!((table.as_str(), files, bytes), ("t", 0, 0)),
            _ => panic!("an empty table is too small"),
        }
        assert!(matches!(ask(&lake, &Over { nodes: vec!["a:1".into()], live: 1, ..Over::here() }, sql).await?, Err(Why::OneNode)));
        crate::guard::ran_here(&lake, sql, 0, std::time::Duration::from_millis(100));
        crate::guard::ran_spread(&lake, sql, std::time::Duration::from_millis(300));
        crate::guard::ran_spread(&lake, sql, std::time::Duration::from_millis(250));
        assert!(matches!(ask(&lake, &two, sql).await?, Err(Why::FasterHere)), "slower spread, twice: it stays here");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A gather's two stages say where each stage runs and where its rows go (EXPLAIN's `stage 1` and `stage 2`).
    #[test]
    fn a_gather_says_where_each_stage_runs_and_where_its_rows_go() {
        use datafusion::physical_plan::{coalesce_partitions::CoalescePartitionsExec, empty::EmptyExec, ExecutionPlan};
        let cut: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::new(EmptyExec::new(Arc::new(datafusion::arrow::datatypes::Schema::empty())))));
        let stages = gather_stages(&cut, 3, "orders");
        assert_eq!(stages.len(), 2);
        assert_eq!(stages[0].runs, "each of 3 members, on its share of orders (this one with the log tail)");
        assert!(stages[0].does.starts_with("EmptyExec"), "{}", stages[0].does);
        assert_eq!(stages[0].to, "the coordinator (here)");
        assert_eq!(stages[1].runs, "here, the coordinator");
        assert!(stages[1].does.starts_with("CoalescePartitionsExec"), "{}", stages[1].does);
        assert!(stages[1].does.ends_with(", then the plan above it"), "{}", stages[1].does);
        assert_eq!(stages[1].to, "the answer");
    }

    /// A forced spread's members open their parts early even where the guard keeps its query on one node (`opens_early`); a
    /// guarded one's don't there, and a write's never do. And a guarded one isn't planned spread at all there (`stays_here`).
    #[tokio::test]
    async fn a_forced_spread_opens_early_where_the_guard_keeps_its_query_on_one_node() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-early-forced-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        let sql = "SELECT count(*) FROM t";
        assert!(opens_early(&lake, sql, false, false), "nothing learned yet: it opens early");
        assert!(!stays_here(&lake, sql, false), "nothing learned yet: its spread is planned");
        crate::guard::ran_here(&lake, sql, 0, std::time::Duration::from_millis(100));
        crate::guard::ran_spread(&lake, sql, std::time::Duration::from_millis(300));
        crate::guard::ran_spread(&lake, sql, std::time::Duration::from_millis(250));
        assert_eq!(crate::guard::settled(&lake, sql), Some(false), "slower spread, twice: it stays on one node");
        assert!(!opens_early(&lake, sql, false, false), "guarded: its spread wouldn't pay");
        assert!(stays_here(&lake, sql, false), "guarded: its spread isn't planned");
        assert!(!stays_here(&lake, sql, true), "forced: it is planned spread anyway");
        crate::guard::ran_spread(&lake, sql, std::time::Duration::from_millis(50));
        assert!(!stays_here(&lake, sql, false), "once faster spread, it spreads again");
        assert!(opens_early(&lake, sql, true, false), "forced: it spreads anyway, so it opens early");
        assert!(!opens_early(&lake, sql, true, true), "a write's: never");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A big file of the lake's own is dealt by byte ranges taken in turn (step 11.12a): each member reads ranges of every
    /// stretch of it, so a filter that keeps a window of a file sorted by its column spreads over them. Twelve ranges of
    /// 120 MB over three members (about four each, interleaved, the file listed once in each part); none under the least;
    /// a small file, one with deleted rows or a lineage, or a keyed or changed table's, whole.
    #[test]
    fn a_big_lake_file_is_dealt_by_ranges_in_turn() {
        let mb = 1u64 << 20;
        let file = |path: &str, bytes| DataFile { path: path.into(), bytes, rows: bytes / 8, ..Default::default() };
        let dealt = |files: Vec<DataFile>, cuts: bool| {
            let (mut parts, mut load) = (vec![Part::default(); 3], vec![0u64; 3]);
            deal_out(&mut parts, &mut load, files.into_iter().flat_map(|f| cut(f, 3, 10 * mb, cuts)));
            parts
        };
        let parts = dealt(vec![file("data/inv/a.parquet", 120 * mb), file("data/inv/b.parquet", 5 * mb)], true);
        let ranges: Vec<Vec<(u64, u64)>> = parts.iter().map(|p| p.splits.iter().map(|s| s.range.expect("a range")).collect()).collect();
        let mut all: Vec<(u64, u64)> = ranges.concat();
        all.sort_unstable();
        assert_eq!(all.len(), 12, "twelve ranges: {all:?}");
        assert!(all[0].0 == 0 && all[11].1 == 120 * mb && all.windows(2).all(|w| w[0].1 == w[1].0), "the whole file, each byte once: {all:?}");
        assert!(ranges.iter().all(|r| (3..=5).contains(&r.len())), "about four a member: {ranges:?}");
        for (from, to) in [(0, 60 * mb), (60 * mb, 120 * mb)] {
            assert!(ranges.iter().all(|r| r.iter().any(|&(a, b)| a < to && from < b)), "each half of the file reaches every member: {ranges:?}");
        }
        let listed = |path: &str| parts.iter().map(|p| p.files.iter().filter(|f| f.path == path).count()).collect::<Vec<_>>();
        assert_eq!(listed("data/inv/a.parquet"), [1, 1, 1], "listed once a part");
        assert_eq!(listed("data/inv/b.parquet").iter().sum::<usize>(), 1, "the small file whole, to one part");
        assert!(parts.iter().flat_map(|p| &p.splits).all(|s| s.file.path == "data/inv/a.parquet"), "the small file uncut");
        assert_eq!(cut(file("x", 25 * mb), 3, 10 * mb, true).len(), 2, "none under the least");
        assert_eq!(cut(file("x", 19 * mb), 3, 10 * mb, true).len(), 1, "under twice the least: whole");
        assert_eq!(cut(file("x", 120 * mb), 1, 10 * mb, true).len(), 1, "one member: whole");
        let deleted = DataFile { deletes: vec![crate::scan::Delete::Positions { path: "d".into(), file: "x".into(), rows: 1, bytes: 1 }], ..file("x", 120 * mb) };
        let adopted = DataFile { lineage: Some(Lineage { first: 0, version: 1, ms: 0 }), ..file("x", 120 * mb) };
        for (f, why) in [(deleted, "deleted rows"), (adopted, "a lineage")] {
            assert_eq!(cut(f, 3, 10 * mb, true).len(), 1, "{why}: whole");
        }
        assert!(dealt(vec![file("data/k/a.parquet", 120 * mb)], false).iter().all(|p| p.splits.is_empty()), "a keyed or changed table's: whole");
    }

    /// A file's ranges hold whole row groups: a read of a range reads the groups whose first page starts in it, so ranges
    /// finer than the groups dealt them unevenly. Six of TPC-H's lineitem files (123 MB, 3.3 M rows, groups of a million
    /// rows starting every 34 MB): in ranges of the least (10 MB) every group started in a range of the first member's;
    /// cut at the groups, each member gets about a third. Starts a file lists (`split_offsets`) are cut at exactly.
    #[test]
    fn a_big_lake_file_is_cut_at_its_row_groups_not_finer() {
        let mb = 1u64 << 20;
        let lineitem = |i: usize| DataFile { path: format!("data/lineitem/{i}.parquet"), bytes: 123 * mb, rows: 3_300_000, ..Default::default() };
        let (mut parts, mut load) = (vec![Part::default(); 3], vec![0u64; 3]);
        deal_out(&mut parts, &mut load, (0..6).flat_map(|i| cut(lineitem(i), 3, 10 * mb, true)));
        let groups = [0, 34 * mb, 68 * mb, 102 * mb]; // (where the writer's groups start: the bytes aren't spread as the rows are)
        let held: Vec<usize> = parts.iter().map(|p| p.splits.iter().map(|s| groups.iter().filter(|&&g| s.range.is_some_and(|(from, to)| (from..to).contains(&g))).count()).sum()).collect();
        assert_eq!(held.iter().sum::<usize>(), 24, "every group once: {held:?}");
        assert!(held.iter().all(|&h| (6..=10).contains(&h)), "about a third of the 24 groups each: {held:?}");
        let known = DataFile { split_offsets: vec![4, 34 * mb, 68 * mb, 102 * mb], ..lineitem(0) };
        let ranges: Vec<(u64, u64)> = cut(known, 3, 10 * mb, true).iter().map(|s| s.range.expect("a range")).collect();
        assert_eq!(ranges, [(0, 34 * mb), (34 * mb, 68 * mb), (68 * mb, 102 * mb), (102 * mb, 123 * mb)], "at the starts it lists");
        let small = DataFile { bytes: 700 << 10, rows: 1_900_000, split_offsets: (0..16).map(|g| 4 + g * (40 << 10)).collect(), ..Default::default() };
        assert!(cut(small, 3, mb, true).iter().all(|s| s.range.is_none()), "a small file whole, though it lists them: its member's cores share it (`morsels`)");
    }

    #[test]
    fn a_stage_groups_its_rows_before_it_hands_them_on() {
        let share = |t: &datafusion::execution::TaskContext| t.session_config().options().execution.skip_partial_aggregation_probe_ratio_threshold;
        let one = SessionContext::new_with_config(crate::optimize::config(SessionConfig::new()));
        assert_eq!(share(&one.task_ctx()), crate::optimize::SKIP_PARTIAL);
        assert_eq!(share(&stage_ctx(&one)), 0.8);
        let set = crate::optimize::config(SessionConfig::new()).set_str("datafusion.execution.skip_partial_aggregation_probe_ratio_threshold", "0.5");
        assert_eq!(share(&stage_ctx(&SessionContext::new_with_config(set))), 0.5);
    }

    /// The shape every node must plan alike holds each aggregate's partial state: the same line with another layout (a
    /// release that changed avg's over small integers, 11-09 audit M12) is another shape.
    #[tokio::test]
    async fn a_shape_holds_its_aggregates_states() -> Result<()> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(2), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        ctx.sql("CREATE TABLE t AS SELECT v % 3 AS g, (v % 10)::INT AS i, (v * 1.5)::DOUBLE AS d FROM generate_series(1, 100) AS s(v)").await?.collect().await?;
        let shaped = |sql: &'static str| {
            let ctx = ctx.clone();
            async move { anyhow::Ok(shape(&ctx.sql(sql).await?.create_physical_plan().await?)) }
        };
        let (small, double) = (shaped("SELECT g, avg(i) FROM t GROUP BY g").await?, shaped("SELECT g, avg(d) FROM t GROUP BY g").await?);
        assert!(small.contains("states=[Int64 Decimal128(38, 0)]"), "small integers' exact sum: {small}");
        assert!(double.contains("states=[Int64 Float64 Float64]"), "a DOUBLE's sum and its error: {double}");
        Ok(())
    }

    /// The query's filter above a share goes into it on every node, whatever that node's scan takes of it, and the share
    /// then reports what the filter leaves of the whole table, as one node's filter above the table does. A share sliced by
    /// ranges filters in a filter of its own, which takes the query's (and the filter above was gone); the leader's share
    /// read from memory takes none (and the filter above stayed). The share reported the whole table's rows where the
    /// filter went in, so its joins planned from those, and a CTE named twice was never held on a member (`reuse::worth`:
    /// TPC-DS q27 and q36 read `store_sales` three times spread); and the nodes must plan alike.
    #[tokio::test]
    async fn a_filter_above_a_share_goes_in_on_every_node_and_leaves_its_size_as_on_one_node() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{stats::Precision, ColumnStatistics, ScalarValue};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{col, lit, BinaryExpr};
        use datafusion::physical_optimizer::{filter_pushdown::FilterPushdown, PhysicalOptimizerRule};
        use datafusion::physical_plan::filter::FilterExec;
        let schema = Arc::new(Schema::new(vec![Field::new("item", DataType::Int64, false), Field::new("qty", DataType::Int64, false)]));
        let below = |c: &str, n: i64| -> Result<Arc<dyn datafusion::physical_plan::PhysicalExpr>> { Ok(Arc::new(BinaryExpr::new(col(c, &schema)?, Operator::Lt, lit(n)))) };
        let rows: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..2000)), Arc::new(Int64Array::from_iter_values((0..2000).map(|i| i % 100)))];
        let batch = RecordBatch::try_new(schema.clone(), rows)?;
        let scan = |parts: usize| datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&vec![vec![batch.clone()]; parts], schema.clone(), None);
        let qty = ColumnStatistics { distinct_count: Precision::Inexact(100), min_value: Precision::Inexact(ScalarValue::Int64(Some(0))), max_value: Precision::Inexact(ScalarValue::Int64(Some(99))), ..Default::default() };
        let estimate = |p: &Arc<dyn ExecutionPlan>| datafusion::physical_plan::statistics::StatisticsContext::new().compute(p.as_ref(), &datafusion::physical_plan::statistics::StatisticsArgs::new()).map(|s| s.num_rows);
        let ranged: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(below("item", 1000)?, scan(2)?)?); // (a member's slice: 1000 rows a part)
        let mut planned = vec![];
        for (input, kept) in [(ranged, 2 * 100), (scan(1)? as Arc<dyn ExecutionPlan>, 200)] {
            let share = ShareExec::new(input, "sales", 10_000, Some("item".into()), Some(vec![ColumnStatistics::new_unknown(), qty.clone()]))?;
            let query: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(below("qty", 10)?, Arc::new(share))?);
            let one_node = estimate(&query)?;
            assert!(matches!(one_node, Precision::Inexact(n) if n < 2000), "the filter's estimate above the whole table: {one_node:?}");
            let pushed = FilterPushdown::new().optimize(query, &Default::default())?;
            assert_eq!(pushed.name(), "ShareExec", "the query's filter went into the share");
            assert_eq!(estimate(&pushed)?, one_node, "the share reports what the filter leaves of the whole table");
            let got: usize = datafusion::physical_plan::collect(pushed.clone(), Arc::new(datafusion::execution::TaskContext::default())).await?.iter().map(|b| b.num_rows()).sum();
            assert_eq!(got, kept, "and its rows are filtered by it, taken by its scan or not");
            planned.push(estimate(&pushed)?);
        }
        assert_eq!(planned[0], planned[1], "every node plans from the same size");
        Ok(())
    }

    /// A full join planned to collect its left side, over two sides each node holds its own keys of (grouped after a
    /// shuffle), doesn't split as it is: each node would answer the other nodes' unmatched rows too. It is shuffled by its
    /// key instead, both sides, and splits: else the whole query went to the plan that shuffles every join (TPC-DS q97 sent
    /// both sales tables across by their date key to meet 366 dates, 2.3 times as slow).
    #[test]
    fn a_full_join_that_fails_collected_is_shuffled_by_its_key() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::physical_plan::{coalesce_partitions::CoalescePartitionsExec, empty::EmptyExec, expressions::Column, joins::{HashJoinExec, PartitionMode}, repartition::RepartitionExec};
        let keyed = |table: &str| -> Arc<dyn ExecutionPlan> {
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
            let share = Arc::new(ShareExec::new(Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)), table, 1000, None, None).unwrap());
            let k = Arc::new(Column::new_with_schema("k", &schema).unwrap()) as Arc<dyn datafusion::physical_plan::PhysicalExpr>;
            Arc::new(RepartitionExec::try_new(share, Partitioning::Hash(vec![k], 4)).unwrap())
        };
        let collected = |how: JoinType| -> Arc<dyn ExecutionPlan> {
            let (left, right) = (keyed("store"), keyed("catalog"));
            let on = vec![(Arc::new(Column::new_with_schema("k", &left.schema()).unwrap()) as _, Arc::new(Column::new_with_schema("k", &right.schema()).unwrap()) as _)];
            Arc::new(HashJoinExec::try_new(Arc::new(CoalescePartitionsExec::new(left)), right, on, None, &how, None, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false).unwrap())
        };
        for how in [JoinType::Full, JoinType::Left] {
            assert_eq!(spread(&collected(how), &mut vec![]), None, "{how}: collected, it doesn't split");
            let shuffled = by_key(collected(how), 4).unwrap();
            assert!(displayable(shuffled.as_ref()).indent(false).to_string().contains("mode=Partitioned"), "{how}: shuffled by its key");
            assert_eq!(spread(&shuffled, &mut vec![]), Some(Spread::Keyed), "{how}: each node its own keys");
        }
        // (an inner join collected splits as it is, and stays)
        assert!(displayable(by_key(collected(JoinType::Inner), 4).unwrap().as_ref()).indent(false).to_string().contains("mode=CollectLeft"));
    }

    /// A table every member reads whole reports each column's distinct values and range, as one node's scan of it does.
    /// Without them a join with it can't tell how many rows it keeps, and the members built the whole customer table where
    /// one node builds the few sales that reach it (TPC-DS q19, q73 at SF10: 500 K rows built on each member).
    #[tokio::test]
    async fn a_table_read_whole_reports_its_columns_as_one_node_does() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{stats::Precision, ColumnStatistics, ScalarValue, Statistics};
        use datafusion::catalog::TableProvider;
        #[derive(Debug)]
        struct Counted(Arc<dyn TableProvider>, Statistics);
        #[async_trait::async_trait]
        impl TableProvider for Counted {
            fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef { self.0.schema() }
            fn table_type(&self) -> datafusion::datasource::TableType { self.0.table_type() }
            fn statistics(&self) -> Option<Statistics> { Some(self.1.clone()) }
            async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, filters: &[datafusion::logical_expr::Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
                self.0.scan(state, projection, filters, limit).await
            }
        }
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true), Field::new("id", DataType::Int64, false)]));
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Inexact(500_000);
        stats.column_statistics[1] = ColumnStatistics {
            distinct_count: Precision::Inexact(500_000),
            min_value: Precision::Inexact(ScalarValue::Int64(Some(1))),
            max_value: Precision::Inexact(ScalarValue::Int64(Some(500_000))),
            ..Default::default()
        };
        let rows = Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![]])?);
        let whole = WholeTable { inner: Arc::new(Counted(rows, stats.clone())), name: "customer".into(), rows: 500_000 };
        let ctx = SessionContext::new();
        let scan = whole.scan(&ctx.state(), Some(&vec![1]), &[], None).await?;
        assert_eq!(scan.name(), "WholeExec");
        let got = datafusion::physical_plan::statistics::StatisticsContext::new().compute(scan.as_ref(), &datafusion::physical_plan::statistics::StatisticsArgs::new())?;
        assert_eq!(got.num_rows, Precision::Inexact(500_000), "the catalog's rows");
        assert_eq!(got.column_statistics, vec![stats.column_statistics[1].clone()], "its id column's, as projected");
        Ok(())
    }

    /// A union of branches spread over the nodes and a branch every node has whole (a rollup's total beside its groups,
    /// TPC-DS q27's and q36's) is spread: the first member alone keeps the whole branch's rows, and nothing moves
    /// (`Exchange::own`). Every branch whole is whole, as before.
    #[test]
    fn a_union_spreads_with_a_branch_every_node_has_whole() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::{empty::EmptyExec, repartition::RepartitionExec, union::UnionExec};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let rows = || Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)) as Arc<dyn ExecutionPlan>;
        let k = datafusion::physical_expr::expressions::col("k", &schema)?;
        let keyed: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(Arc::new(ShareExec::new(rows(), "sales", 1000, None, None)?), Partitioning::Hash(vec![k], 4))?);
        let whole = || Arc::new(ShareExec::of(rows(), "store", 10, true)) as Arc<dyn ExecutionPlan>;
        let total = whole();
        let union = UnionExec::try_new(vec![keyed.clone(), total.clone()])?;
        let mut exchanges = vec![];
        assert_eq!(spread(&union, &mut exchanges), Some(Spread::Split), "spread, each node its own rows");
        let own: Vec<_> = exchanges.iter().filter(|x| x.own).collect();
        assert!(own.len() == 1 && own[0].whole && Arc::ptr_eq(&own[0].plan, &total), "the whole branch's own output kept by one member: {}", exchanges.len());
        assert_eq!(exchanges.iter().filter(|x| !x.own && Arc::ptr_eq(&x.plan, &keyed)).count(), 1, "the keyed branch shuffled");
        assert_eq!(spread(&UnionExec::try_new(vec![whole(), whole()])?, &mut vec![]), Some(Spread::Whole), "every branch whole: whole");
        Ok(())
    }

    /// INTERSECT ALL's count over two keyed inputs is keyed only when it counts each partition alone: one that counts
    /// all of its input at once is not taken as keyed, whatever a node's partitions (11-29 audit L5).
    #[tokio::test]
    async fn a_count_is_keyed_only_when_it_counts_each_partition_alone() -> Result<()> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::physical_plan::{repartition::RepartitionExec, Partitioning, PhysicalExpr};
        for partitions in [1, 2] {
            let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(partitions), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
            let plan = ctx.sql("SELECT a FROM (VALUES (1), (2)) AS l(a) INTERSECT ALL SELECT a FROM (VALUES (2)) AS r(a)").await?.create_physical_plan().await?;
            let mut counts = None;
            plan.apply(|p| {
                Ok(match p.name() == "CountsExec" {
                    true => {
                        counts = Some(p.clone());
                        TreeNodeRecursion::Stop
                    }
                    false => TreeNodeRecursion::Continue,
                })
            })?;
            let counts = counts.expect("INTERSECT ALL is counted");
            let c = counts.downcast_ref::<crate::set_all::CountsExec>().expect("a CountsExec");
            assert_eq!(c.partitioned(), partitions > 1);
            let (l, r) = c.keys();
            // (each side sliced over the nodes, then hashed by its keys: keyed, as a shuffle makes it)
            let keyed = |side: &Arc<dyn ExecutionPlan>, keys: &[Arc<dyn PhysicalExpr>]| -> Result<Arc<dyn ExecutionPlan>> {
                let shared: Arc<dyn ExecutionPlan> = Arc::new(ShareExec::new(side.clone(), "t", 2, None, None)?);
                Ok(Arc::new(RepartitionExec::try_new(shared, Partitioning::Hash(keys.to_vec(), 2))?))
            };
            let over_keyed = datafusion::physical_plan::execution_plan::replace_children_if_necessary(counts.clone(), vec![keyed(counts.children()[0], l)?, keyed(counts.children()[1], r)?])?;
            assert_eq!(spread(&over_keyed, &mut vec![]), (partitions > 1).then_some(Spread::Keyed), "over {partitions} partitions");
        }
        Ok(())
    }

    /// A probe step waits for its join's build keys only when the build keeps at most half the rows of the tables it reads
    /// (`worth_waiting`): filtered customers against every order do (TPC-H q22), the whole customer table doesn't (q13: its
    /// keys pass every order, and the orders' step only waited, 1.90 s at once without the wait and 2.60 s with it).
    #[test]
    fn a_probe_waits_for_a_filtered_builds_keys_but_not_for_a_whole_tables() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{stats::Precision, ColumnStatistics, ScalarValue};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{col, lit, BinaryExpr};
        use datafusion::physical_optimizer::{filter_pushdown::FilterPushdown, PhysicalOptimizerRule};
        use datafusion::physical_plan::filter::FilterExec;
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false), Field::new("balance", DataType::Int64, false)]));
        // (each column's range from the catalog, as a spread plan has it: a filter's estimate then follows the range it keeps)
        let balance = ColumnStatistics { distinct_count: Precision::Inexact(100), min_value: Precision::Inexact(ScalarValue::Int64(Some(0))), max_value: Precision::Inexact(ScalarValue::Int64(Some(99))), ..Default::default() };
        let share = |table: &str, rows| -> Result<Arc<dyn ExecutionPlan>> {
            let columns = Some(vec![ColumnStatistics::new_unknown(), balance.clone()]);
            Ok(Arc::new(ShareExec::new(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema.clone()).with_partitions(2)), table, rows, None, columns)?))
        };
        let orders = share("orders", 15_000_000)?;
        let customers = share("customer", 1_500_000)?;
        let query: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(Arc::new(BinaryExpr::new(col("balance", &schema)?, Operator::Lt, lit(10i64))), customers.clone())?);
        let filtered = FilterPushdown::new().optimize(query, &Default::default())?;
        assert_eq!(filtered.name(), "ShareExec", "the query's filter went into the share, as in a spread step");
        assert!(worth_waiting(&filtered, &orders), "filtered customers (a tenth of them, by the filter's estimate): the orders wait");
        assert!(!worth_waiting(&customers, &orders), "every customer: the orders don't wait");
        assert!(!worth_waiting(&filtered, &share("part", 500_000)?), "a probe under four times the build (150 K) doesn't");
        Ok(())
    }

    /// A build expected over 2 M rows still has its probe wait when the keys it hashes are few against the probe's
    /// (`keys`, `distinct`): TPC-DS q82's items filtered to a hundredth (1,020 of 102 K) and joined to inventory, expected
    /// 10 M rows, carry at most 1,020 item keys, and store_sales' 102 K items drop under them. Against a probe whose items
    /// are 1,500, or not known, it doesn't wait, as before.
    #[test]
    fn a_probe_waits_for_a_build_of_many_rows_but_few_keys() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{stats::Precision, ColumnStatistics, JoinType, NullEquality, ScalarValue};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{col, lit, BinaryExpr};
        use datafusion::physical_plan::{filter::FilterExec, joins::{HashJoinExec, PartitionMode}, projection::ProjectionExec, repartition::RepartitionExec};
        let distinct = |n| ColumnStatistics { distinct_count: Precision::Inexact(n), ..Default::default() };
        let price = ColumnStatistics { distinct_count: Precision::Inexact(100), min_value: Precision::Inexact(ScalarValue::Int64(Some(0))), max_value: Precision::Inexact(ScalarValue::Int64(Some(99))), ..Default::default() };
        let share = |names: [&str; 2], table: &str, rows, columns: Vec<ColumnStatistics>| -> Result<Arc<dyn ExecutionPlan>> {
            let schema = Arc::new(Schema::new(names.map(|n| Field::new(n, DataType::Int64, false)).to_vec()));
            Ok(Arc::new(ShareExec::new(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema).with_partitions(2)), table, rows, None, Some(columns))?))
        };
        let hashed = |p: Arc<dyn ExecutionPlan>, key: &str| -> Result<Arc<dyn ExecutionPlan>> {
            let k = col(key, &p.schema())?;
            Ok(Arc::new(RepartitionExec::try_new(p, Partitioning::Hash(vec![k], 3))?))
        };
        let item = share(["i_item_sk", "i_price"], "item", 102_000, vec![distinct(102_000), price])?;
        let cheap: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(Arc::new(BinaryExpr::new(col("i_price", &item.schema())?, Operator::Lt, lit(1i64))), item)?);
        let inventory = share(["inv_item_sk", "inv_date_sk"], "inventory", 1_000_000_000, vec![distinct(102_000), distinct(1_000)])?;
        let on = vec![(col("i_item_sk", &cheap.schema())?, col("inv_item_sk", &inventory.schema())?)];
        let joined: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(cheap, inventory, on, None, &JoinType::Inner, None, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false)?);
        let picked = [("inv_date_sk", 3), ("i_item_sk", 0)].map(|(n, i)| (Arc::new(datafusion::physical_expr::expressions::Column::new(n, i)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>, n.to_string()));
        let build = hashed(Arc::new(ProjectionExec::try_new(picked.to_vec(), joined)?), "i_item_sk")?;
        assert!(rows(&build).is_some_and(|b| b > 2_000_000), "the build is expected over 2 M rows: {:?}", rows(&build));
        assert!(keys(&build).is_some_and(|k| (1_000..=1_100).contains(&k)), "its item keys: the cheap items' 1,020, through the projection and the join: {:?}", keys(&build));
        let sales = |items| share(["ss_item_sk", "ss_price"], "store_sales", 400_000_000, vec![distinct(items), ColumnStatistics::new_unknown()]);
        assert!(worth_waiting(&build, &hashed(sales(102_000)?, "ss_item_sk")?), "store_sales over 102 K items waits for the cheap items' keys");
        assert!(!worth_waiting(&build, &hashed(sales(1_500)?, "ss_item_sk")?), "over 1,500 items they drop under half: no wait");
        let unknown = share(["ss_item_sk", "ss_price"], "store_sales", 400_000_000, vec![ColumnStatistics::new_unknown(), ColumnStatistics::new_unknown()])?;
        assert!(!worth_waiting(&build, &hashed(unknown, "ss_item_sk")?), "its items not known: no wait, as before");
        Ok(())
    }

    /// A join that would send its build side whole to every node hashes both sides by the key instead once the build is a
    /// fifth of its probe or more on 3 nodes (`hashed_big`); a smaller build is still sent, a whole one doesn't move, and a
    /// query not spread over nodes is left alone. A share weighs rows, not bytes: one node's scan of the files reports no
    /// bytes, and DataFusion weighs bytes before rows when it picks a join's build side.
    #[test]
    fn a_build_side_too_big_to_send_to_every_node_is_hashed_with_its_probe() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let side = |rows, whole| -> Arc<dyn ExecutionPlan> { Arc::new(ShareExec::of(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema.clone()).with_partitions(2)), "t", rows, whole)) };
        let mode = |build, probe, nodes| -> Result<PartitionMode> {
            let on = vec![(datafusion::physical_expr::expressions::col("k", &schema)?, datafusion::physical_expr::expressions::col("k", &schema)?)];
            let j: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(build, probe, on, None, &JoinType::Inner, None, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false)?);
            let mut config = datafusion::common::config::ConfigOptions::new();
            config.extensions.insert(Spreading { nodes });
            let out = hashed_big(j, &config)?;
            Ok(*out.downcast_ref::<HashJoinExec>().expect("still a hash join").partition_mode())
        };
        let stats = datafusion::physical_plan::statistics::StatisticsContext::new().compute(side(10, false).as_ref(), &datafusion::physical_plan::statistics::StatisticsArgs::new())?;
        assert_eq!(stats.total_byte_size, datafusion::common::stats::Precision::Absent, "a share reports no bytes");
        assert_eq!(mode(side(10_000, false), side(30_000, false), 3)?, PartitionMode::Partitioned, "a third of the probe: hashed with it");
        assert_eq!(mode(side(6_000, false), side(30_000, false), 3)?, PartitionMode::Partitioned, "a fifth: as cheap either way, hashed");
        assert_eq!(mode(side(5_000, false), side(30_000, false), 3)?, PartitionMode::CollectLeft, "less: sent to every node");
        assert_eq!(mode(side(10_000, false), side(30_000, false), 2)?, PartitionMode::Partitioned, "on 2 nodes a third is the line");
        assert_eq!(mode(side(9_000, false), side(30_000, false), 2)?, PartitionMode::CollectLeft, "under it, sent");
        assert_eq!(mode(side(10_000, true), side(30_000, false), 3)?, PartitionMode::CollectLeft, "read whole on every node: nothing sent");
        assert_eq!(mode(side(10_000, false), side(30_000, false), 0)?, PartitionMode::CollectLeft, "not spread that way: left alone");
        Ok(())
    }

    /// A semi join's build side read whole on every node, each keeping its own keys (`Exchange::own`), filters the scans
    /// of its shuffled probe side by its keys, as a shuffled build side does (`filters`), where they drop much of it
    /// (`worth_waiting`): every node hashes all of them. A whole table's keys pass every probe row, and filter nothing;
    /// a probe side read whole sends nothing, and keeps no filter.
    #[test]
    fn a_build_side_read_whole_filters_its_shuffled_probe_side() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{lit, BinaryExpr};
        use datafusion::physical_plan::{empty::EmptyExec, expressions::Column, filter::FilterExec, joins::{HashJoinExec, PartitionMode}, repartition::RepartitionExec};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let k = || Arc::new(Column::new_with_schema("k", &schema).unwrap()) as Arc<dyn datafusion::physical_plan::PhysicalExpr>;
        let rows = || Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)) as Arc<dyn ExecutionPlan>;
        let hashed = |p: Arc<dyn ExecutionPlan>| Arc::new(RepartitionExec::try_new(p, Partitioning::Hash(vec![k()], 4)).unwrap()) as Arc<dyn ExecutionPlan>;
        // (half a million customers, every node reads them whole, keys 0 to 499,999; the 10 of a few counties)
        let customers = |few: bool| {
            let mut all = ShareExec::of(rows(), "customer", 500_000, true);
            let mut stats = datafusion::common::Statistics::new_unknown(&schema);
            stats.num_rows = datafusion::common::stats::Precision::Inexact(500_000);
            stats.column_statistics[0] = datafusion::common::ColumnStatistics::new_unknown()
                .with_min_value(datafusion::common::stats::Precision::Exact(datafusion::common::ScalarValue::Int64(Some(0))))
                .with_max_value(datafusion::common::stats::Precision::Exact(datafusion::common::ScalarValue::Int64(Some(499_999))))
                .with_distinct_count(datafusion::common::stats::Precision::Inexact(500_000));
            all.stats = Arc::new(stats);
            let all = Arc::new(all) as Arc<dyn ExecutionPlan>;
            hashed(match few {
                true => Arc::new(FilterExec::try_new(Arc::new(BinaryExpr::new(k(), Operator::Lt, lit(10i64))), all).unwrap()),
                false => all,
            })
        };
        let sales = || hashed(Arc::new(ShareExec::new(rows(), "store_sales", 4_000_000, None, None).unwrap()));
        let semi = |how: JoinType, left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let on = vec![(k(), k())];
            Arc::new(HashJoinExec::try_new(left.clone(), right.clone(), on, None, &how, None, PartitionMode::Partitioned, NullEquality::NullEqualsNothing, false).unwrap())
        };
        for (how, few, customers_build, filtered) in [(JoinType::LeftSemi, true, true, true), (JoinType::LeftSemi, false, true, false), (JoinType::RightSemi, true, false, false)] {
            let (customers, sales) = (customers(few), sales());
            let join = if customers_build { semi(how, &customers, &sales) } else { semi(how, &sales, &customers) };
            let mut exchanges = vec![];
            assert_eq!(spread(&join, &mut exchanges), Some(Spread::Keyed), "{how}");
            let at = |p: &Arc<dyn ExecutionPlan>| exchanges.iter().position(|x| Arc::ptr_eq(&x.plan, p)).unwrap();
            assert!(exchanges[at(&customers)].own && !exchanges[at(&sales)].own, "{how}: the customers stay on every node, each its own");
            let want = match filtered {
                true => vec![crate::join_filters::Join { build: at(&customers), probe: at(&sales) }], // (the sales sent to meet them)
                false => vec![], // (every customer's keys pass every sale; or the customers stay: nothing to drop before it is sent)
            };
            assert_eq!(filters(&join, &exchanges), want, "{how}, a few customers {few}");
        }
    }

    /// A shuffle by the key its rows were sent by stays within each node (`kept`), and the join of the exchange that sent
    /// them doesn't adapt (`relied`): TPC-DS q35's customers, each node keeping its own (an `own` exchange), met their
    /// store sales and their demographics (read whole), and were shuffled by their key again to meet their web sales.
    /// Not by another key, into other partitions, from a side an outer join pads, or past a join of two shuffled sides.
    #[test]
    fn a_shuffle_by_the_key_its_rows_were_sent_by_stays_within_each_node() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{JoinType, NullEquality};
        use datafusion::physical_plan::{coalesce_partitions::CoalescePartitionsExec, empty::EmptyExec, expressions::Column, joins::{HashJoinExec, PartitionMode}, repartition::RepartitionExec};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("d", DataType::Int64, true)]));
        let col = |name: &str, at: usize| Arc::new(Column::new(name, at)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>;
        let rows = || Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)) as Arc<dyn ExecutionPlan>;
        let hashed = |p: Arc<dyn ExecutionPlan>, by: (&str, usize), parts: usize| Arc::new(RepartitionExec::try_new(p, Partitioning::Hash(vec![col(by.0, by.1)], parts)).unwrap()) as Arc<dyn ExecutionPlan>;
        let whole = |t: &str| Arc::new(ShareExec::of(rows(), t, 500_000, true)) as Arc<dyn ExecutionPlan>;
        let share = |t: &str| Arc::new(ShareExec::new(rows(), t, 4_000_000, None, None).unwrap()) as Arc<dyn ExecutionPlan>;
        let join = |l: &Arc<dyn ExecutionPlan>, r: &Arc<dyn ExecutionPlan>, on: (&str, usize), how: JoinType, mode: PartitionMode, keep: Option<Vec<usize>>| -> Arc<dyn ExecutionPlan> {
            let on = vec![(col(on.0, on.1), col(on.0, on.1))];
            Arc::new(HashJoinExec::try_new(l.clone(), r.clone(), on, None, &how, keep, mode, NullEquality::NullEqualsNothing, false).unwrap())
        };
        let (customers, sales) = (hashed(whole("customer"), ("k", 0), 4), hashed(share("store_sales"), ("k", 0), 4));
        let bought = join(&customers, &sales, ("k", 0), JoinType::LeftSemi, PartitionMode::Partitioned, None);
        let built: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(bought));
        let demographics = join(&built, &whole("customer_demographics"), ("d", 1), JoinType::Inner, PartitionMode::CollectLeft, Some(vec![0, 1]));
        // (the web sales few: waiting for the customers' keys wouldn't pay, `keys_sent`)
        let (again, web) = (hashed(demographics.clone(), ("k", 0), 4), hashed(Arc::new(ShareExec::new(rows(), "web_sales", 1_000, None, None).unwrap()), ("k", 0), 4));
        let marked = join(&again, &web, ("k", 0), JoinType::LeftMark, PartitionMode::Partitioned, None);
        let mut exchanges = vec![];
        assert_eq!(spread(&marked, &mut exchanges), Some(Spread::Keyed));
        let at = |exchanges: &[Exchange], p: &Arc<dyn ExecutionPlan>| exchanges.iter().position(|x| Arc::ptr_eq(&x.plan, p));
        assert_eq!(exchanges.len(), 3, "the customers kept, the store sales and the web sales sent; the customers' rows sent nowhere again");
        assert_eq!((at(&exchanges, &again), at(&exchanges, &web).is_some()), (None, true));
        assert_eq!(relied(&marked, &exchanges), vec![at(&exchanges, &customers).unwrap()], "no join of the customers' exchange adapts");
        // (half a billion catalog sales: the customers who bought in stores are sent after all, rows to where they are, so
        // their keys keep most catalog sales from moving)
        let (built, catalog) = (hashed(Arc::new(CoalescePartitionsExec::new(join(&customers, &sales, ("k", 0), JoinType::LeftSemi, PartitionMode::Partitioned, None))), ("k", 0), 4), hashed(Arc::new(ShareExec::new(rows(), "catalog_sales", 500_000_000, None, None).unwrap()), ("k", 0), 4));
        let marked = join(&built, &catalog, ("k", 0), JoinType::LeftMark, PartitionMode::Partitioned, None);
        let mut exchanges = vec![];
        assert_eq!(spread(&marked, &mut exchanges), Some(Spread::Keyed));
        assert!(at(&exchanges, &built).is_some() && worth_waiting(&built, &catalog), "sent for its keys");
        assert_eq!(filters(&marked, &exchanges), vec![crate::join_filters::Join { build: at(&exchanges, &built).unwrap(), probe: at(&exchanges, &catalog).unwrap() }]);
        // (another key, or the same into other partitions: each row hashes elsewhere)
        for (other, why) in [(hashed(demographics.clone(), ("d", 1), 4), "by their demographics"), (hashed(demographics.clone(), ("k", 0), 8), "into 8 partitions")] {
            let mut exchanges = vec![];
            assert_eq!(spread(&other, &mut exchanges), Some(Spread::Keyed), "{why}");
            assert!(at(&exchanges, &other).is_some() && relied(&other, &exchanges).is_empty(), "{why}: sent");
        }
        // (a left join keeps every customer, its sales padded with NULLs where they bought nothing)
        let padded = join(&customers, &sales, ("k", 0), JoinType::Left, PartitionMode::Partitioned, None);
        for (by, kept) in [(("k", 0), true), (("k", 2), false)] {
            let p = hashed(padded.clone(), by, 4);
            let mut exchanges = vec![];
            assert_eq!(spread(&p, &mut exchanges), Some(Spread::Keyed));
            assert_eq!(at(&exchanges, &p).is_none(), kept, "by the {} side's key", if kept { "kept" } else { "padded" });
        }
        // (two shuffled sides: either may go whole to every node after all, the other's rows staying where they were made)
        let met = join(&hashed(share("store_returns"), ("k", 0), 4), &sales, ("k", 0), JoinType::Inner, PartitionMode::Partitioned, Some(vec![0, 1]));
        let p = hashed(Arc::new(CoalescePartitionsExec::new(met)), ("k", 0), 4);
        let mut exchanges = vec![];
        assert_eq!(spread(&p, &mut exchanges), Some(Spread::Keyed));
        assert!(at(&exchanges, &p).is_some(), "past a join of two shuffled sides: sent");
    }

    /// A ranking's top K of each partition (`optimize::LoneRanking`) spreads as a window over its partitions does: each
    /// node keeps the top K of the partitions sent to it, by key. Over rows not sent by key, a partition's rows are on
    /// every node, and it doesn't. TPC-DS q67 ran on one node with it, its top K refused (GCP 12-12d).
    #[test]
    fn a_rankings_top_k_of_each_partition_spreads_as_its_window_does() {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::{empty::EmptyExec, expressions::Column, repartition::RepartitionExec};
        use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let col = |name: &str, at: usize| Arc::new(Column::new(name, at)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>;
        let sales = Arc::new(ShareExec::new(Arc::new(EmptyExec::new(schema.clone()).with_partitions(2)), "store_sales", 4_000_000, None, None).unwrap()) as Arc<dyn ExecutionPlan>;
        let order = || LexOrdering::new([PhysicalSortExpr::new_default(col("k", 0)), PhysicalSortExpr::new(col("v", 1), SortOptions { descending: true, nulls_first: true })]).unwrap();
        let top = |input: Arc<dyn ExecutionPlan>| Arc::new(PartitionedTopKExec::try_new(input, order(), 1, 100, WindowFnKind::Rank).unwrap()) as Arc<dyn ExecutionPlan>;
        let keyed = Arc::new(RepartitionExec::try_new(sales.clone(), Partitioning::Hash(vec![col("k", 0)], 4)).unwrap()) as Arc<dyn ExecutionPlan>;
        assert_eq!(spread(&top(keyed), &mut vec![]), Some(Spread::Keyed), "over its rows sent by key");
        assert_eq!(spread(&top(sales), &mut vec![]), None, "over each node's share as it is");
    }

    /// A lost member's parts cut into shares (`dealt_again`): each file, split and manifest of a table dealt by size is in exactly
    /// one share (its splits in the share that lists their file), its tail is in one, and a ranged table's files are in every
    /// share, with the ranges meeting end to end.
    #[test]
    fn a_lost_parts_shares_hold_each_file_once() {
        use crate::table_formats::Split;
        let file = |path: &str, bytes: u64, lo: &str, hi: &str| DataFile {
            path: path.into(),
            rows: 1,
            bytes,
            stats: [("k".to_string(), (lo.to_string(), hi.to_string()))].into_iter().collect(),
            ..Default::default()
        };
        let whole = |path: &str, bytes: u64| DataFile { path: path.into(), rows: 1, bytes, ..Default::default() };
        let sliced = Part {
            table: "sliced".into(),
            files: vec![file("a.parquet", 100, "10", "19"), file("b.parquet", 100, "20", "29")],
            range: Some(crate::ranges::Range {
                column: "k".into(),
                lo: Some("10".into()),
                hi: Some("30".into()),
                t: Some(datafusion::arrow::datatypes::DataType::Int64),
            }),
            ..Default::default()
        };
        let cut = whole("s.parquet", 100);
        let dealt = Part {
            table: "dealt".into(),
            files: vec![whole("w1.parquet", 50), whole("w2.parquet", 70), cut.clone()],
            manifests: vec![Manifest { path: "m.json".into(), files: 1, rows: 1, bytes: 30, ..Default::default() }],
            splits: vec![
                Split { file: cut.clone(), range: Some((0, 40)) },
                Split { file: cut, range: Some((40, 100)) },
            ],
            tail: Some((5, 9)),
            ..Default::default()
        };
        let shared = dealt_again(&[sliced, dealt], 2).expect("a cut for two shares");
        assert_eq!(shared.len(), 2);
        let of = |table: &str| -> Vec<&Part> { shared.iter().flatten().filter(|p| p.table == table).collect() };

        let parts = of("dealt");
        let mut paths: Vec<&str> = parts.iter().flat_map(|p| p.files.iter().map(|f| f.path.as_str())).collect();
        paths.sort();
        assert_eq!(paths, ["s.parquet", "w1.parquet", "w2.parquet"], "each file in one share");
        let manifests: Vec<&str> = parts.iter().flat_map(|p| p.manifests.iter().map(|m| m.path.as_str())).collect();
        assert_eq!(manifests, ["m.json"], "the manifest in one share");
        let mut split: Vec<(u64, u64)> = parts.iter().flat_map(|p| p.splits.iter().filter_map(|s| s.range)).collect();
        split.sort();
        assert_eq!(split, [(0, 40), (40, 100)], "each split once");
        for p in &parts {
            for s in &p.splits {
                assert!(p.files.iter().any(|f| f.path == s.file.path), "a split's file is in its share");
            }
        }
        assert_eq!(parts.iter().filter(|p| p.tail.is_some()).count(), 1, "the tail once");

        let ranges = of("sliced");
        assert_eq!(ranges.len(), 2);
        assert!(ranges.iter().all(|p| p.files.len() == 2), "a ranged table's files in every share");
        let (first, second) = (ranges[0].range.as_ref().unwrap(), ranges[1].range.as_ref().unwrap());
        assert_eq!(first.lo.as_deref(), Some("10"), "the first share's lo is the range's own");
        assert_eq!(first.hi, second.lo, "the ranges meet");
        assert_eq!(second.hi.as_deref(), Some("30"), "the last share's hi is the range's own");
    }

    /// What may be dealt again is a list (`by_rows`): a filter with a sum and a count of DISTINCT rows, and an ORDER BY
    /// alone, are on it; a window, an array, any value, a first value, a sum of DISTINCT rows, a LIMIT, and an ORDER BY
    /// with one are not.
    #[tokio::test]
    async fn what_may_be_dealt_again_is_a_list() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        async fn listed(ctx: &SessionContext, sql: &str) -> Result<bool> {
            Ok(by_rows(&ctx.sql(sql).await?.create_physical_plan().await?))
        }
        let ctx = SessionContext::new();
        let g: ArrayRef = Arc::new(Int64Array::from_iter_values((0..100).map(|i| i % 3)));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100));
        ctx.register_batch("t", RecordBatch::try_from_iter([("g", g), ("x", x)])?)?;
        let filtered = "SELECT g, sum(x), count(DISTINCT x) FROM t WHERE x > 1 GROUP BY g";
        assert!(listed(&ctx, filtered).await?, "a filter, a sum, a count of DISTINCT");
        assert!(listed(&ctx, "SELECT x FROM t ORDER BY x").await?, "an ORDER BY alone");
        assert!(!listed(&ctx, "SELECT g, row_number() OVER (ORDER BY x) FROM t").await?, "a window");
        assert!(!listed(&ctx, "SELECT g, array_agg(x) FROM t GROUP BY g").await?, "an array");
        assert!(!listed(&ctx, "SELECT g, any_value(x) FROM t GROUP BY g").await?, "any value");
        assert!(!listed(&ctx, "SELECT g, first_value(x) FROM t GROUP BY g").await?, "a first value");
        // (one DISTINCT alone becomes a grouping of its own, whose sum is a plain one)
        assert!(!listed(&ctx, "SELECT g, sum(DISTINCT x), sum(DISTINCT x % 7) FROM t GROUP BY g").await?, "sums of DISTINCT rows");
        assert!(!listed(&ctx, "SELECT x FROM t LIMIT 5").await?, "a LIMIT");
        assert!(!listed(&ctx, "SELECT x FROM t ORDER BY x LIMIT 5").await?, "an ORDER BY with a LIMIT");
        Ok(())
    }

    /// A job over a table `t (k, v)` of 1000 rows in one file, opened as a shuffle's coordinator opens it (`Job::open`) for `sql`,
    /// with the lake and its directory (to remove after): the lake goes with the job it made.
    async fn job_over_t(sql: &str) -> Result<(Arc<Lake>, std::path::PathBuf, Arc<Job>)> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let dir = std::env::temp_dir().join(format!("pondra-shares-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(dir.join("data/t"))?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let path = "data/t/a.parquet";
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, schema.clone(), None)?;
        let (k, v) = (Int64Array::from_iter_values(0..1000), Int64Array::from_iter_values((0..1000).map(|i| i % 7)));
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(k), Arc::new(v)])?)?;
        w.close()?;
        let lake = Lake::open(dir.to_str().expect("a path"), true, false, NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"], ["v", "Int64"]]}"#).await?;
        let file = DataFile { path: path.into(), rows: 1000, bytes: std::fs::metadata(dir.join(path))?.len(), ..Default::default() };
        let id = uuid::Uuid::new_v4().to_string();
        let sh = Shuffle { id: id.clone(), nodes: vec!["a:1".into(), "b:1".into()], me: 1, step: 0, how: How::Partitioned, splits: vec![], broadcasts: vec![], filters: vec![], again: false, in_store: false, streamed: true, hosts: Hosts::default(), share: None, write: None, placed: None };
        let s = Slice { parts: vec![Part { table: "t".into(), files: vec![file], ..Default::default() }], shuffle: Some(sh), id, partitions: 2, ..Slice::of(&lake, sql, &["t".to_string()], &[], lake.visible()) };
        let job = Job::open(&lake, &s, &crate::rights::Scope::everything()).await?.context("a job")?;
        Ok((lake, dir, job))
    }

    /// A step played in shares answers as its member's one (`joined`): what the shares sent every member's partitions added up cell
    /// by cell (a share with fewer partitions counts 0 beyond its own), no rows (a step dealt again is never the last), and the
    /// shape of the answer is the first share's that differs from the job's, as a member's is.
    #[tokio::test]
    async fn a_steps_shares_answer_as_one() -> Result<()> {
        let (_lake, dir, job) = job_over_t("SELECT k % 10 AS n, count(*) AS c FROM t GROUP BY k % 10").await?;
        let shape = job.shape.clone();
        let answer = |shape: &str, sent: &str| (format!("{shape}\n{sent}\nnull"), Vec::<Spill>::new());
        let two = [answer(&shape, "[[1,2],[3]]"), answer(&shape, "[[10,20,30],[4]]")];
        let (reply, parts) = joined(&job, 0, &two)?;
        assert_eq!(reply, format!("{shape}\n[[11,22,30],[7]]\nnull"), "the sent cells added up, a missing one counted as 0");
        assert!(parts.is_empty(), "a step played in shares gives no rows");
        let apart = [answer(&shape, "[[1]]"), answer("another shape", "[[2]]")];
        let (reply, _) = joined(&job, 0, &apart)?;
        assert!(reply.starts_with("another shape\n"), "the shape another share planned is the answer's: {reply}");
        assert!(joined(&job, 0, &[answer(&shape, "[[1]]"), answer(&shape, "[[2")]).is_err(), "an answer cut short isn't a share that sent nothing");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Where a lost member's pieces lie once some of its steps are played in shares (`Shuffle::sources`, `Shuffle::key`): a live
    /// member's with it; a stand-in's under its one job; a share's one source each, under its own key; and the hosts go through
    /// serde with their shares, but not their parts (only the coordinator has those).
    #[test]
    fn where_a_lost_members_pieces_lie() -> Result<()> {
        let nodes: Vec<String> = ["a:1", "b:1", "c:1"].map(String::from).to_vec();
        let mut hosts = Hosts::default();
        hosts.stand_in(&nodes, &[2], 2); // (member 2 gone: the next live member after it, a:1, stands in for it)
        hosts.shared.push(Shared { member: 2, steps: vec![0], hosts: vec!["a:1".into(), "b:1".into()], parts: Default::default() });
        let at = |me: usize, step: usize, share: Option<usize>| Shuffle { id: "s".into(), nodes: nodes.clone(), me, step, how: How::Partitioned, splits: vec![], broadcasts: vec![], filters: vec![], again: false, in_store: false, streamed: false, hosts: hosts.clone(), share, write: None, placed: None };
        let pieces = |sh: &Shuffle, i: usize, k: usize| sh.sources(i, k).into_iter().map(|s| (s.member, s.host, s.key)).collect::<Vec<_>>();
        let (sh, later) = (at(0, 0, None), at(0, 1, None));
        assert_eq!(pieces(&sh, 1, 0), [(1, "b:1".to_string(), "s".to_string())], "a live member's pieces: with it, under the shuffle's key");
        assert_eq!(pieces(&sh, 2, 0), [(2, "a:1".to_string(), "s~2.0".to_string()), (2, "b:1".to_string(), "s~2.1".to_string())], "a share's: one source each, in share order");
        assert_eq!(pieces(&later, 2, 1), [(2, "a:1".to_string(), "s~2".to_string())], "a step not in shares: the stand-in's one job");
        assert_eq!(at(2, 0, None).key(), "s~2", "a stand-in's job");
        assert_eq!(at(2, 0, Some(1)).key(), "s~2.1", "a share's job, apart from the stand-in's and the others'");
        assert_eq!(shuffle_of("s~2.1"), "s", "a share's key is the shuffle's");
        let back: Hosts = serde_json::from_str(&serde_json::to_string(&hosts)?)?;
        assert_eq!(back.on(&nodes, 2), "a:1", "the stand-in goes with the hosts");
        let shared = back.share_of(2, 0).context("the share of step 0")?;
        assert_eq!((shared.hosts.len(), shared.parts.len()), (2, 0), "its hosts, and no parts over the wire");
        assert!(back.share_of(2, 1).is_none(), "step 1 is not in shares");
        Ok(())
    }

    /// Which steps of a lost member's part may be dealt again (`Job::shareable`, step 11a): those that read tables and no exchange,
    /// and only where no step's rows are taken in an order that matters (`by_rows`). A GROUP BY over a GROUP BY: its first step
    /// alone. With a window between them, none, as a window keeps rows by their order; but one over every row runs in the last step,
    /// which has them all on each member, so one member's alone is taken; and none where only its first rows are asked for, as each
    /// member keeps its own best before it (`best_rows.rs`). A step that reads a scalar subquery's
    /// answer is not dealt again, but the subquery's own step is. A top K over a GROUP BY is in the last step, so it keeps its steps.
    #[tokio::test]
    async fn which_steps_are_dealt_again() -> Result<()> {
        let groups = "SELECT n, sum(c) AS s FROM (SELECT k % 10 AS n, count(*) AS c FROM t GROUP BY k % 10) GROUP BY n";
        let (lake, dir, job) = job_over_t(groups).await?;
        assert_eq!(job.shareable(), vec![0], "groups over groups: its first step alone");
        drop((lake, job));
        let ranked = |over: &str, of: &str| format!("SELECT m, sum(c) AS s FROM (SELECT m, c, row_number() OVER ({over}ORDER BY c) AS r FROM (SELECT k % 10 AS n, v % 3 AS m, count(*) AS c FROM t GROUP BY k % 10, v % 3)) WHERE r {of} 3 GROUP BY m");
        let (lake, _, job) = job_over_t(&ranked("PARTITION BY n ", "<=")).await?;
        assert_eq!(job.shareable(), Vec::<usize>::new(), "a window between the groups: none");
        drop((lake, job));
        let (lake, _, job) = job_over_t(&ranked("", ">")).await?;
        assert_eq!((job.whole, job.shareable()), (true, vec![0]), "a window over every row, in the last step");
        drop((lake, job));
        let (lake, _, job) = job_over_t(&ranked("", "<=")).await?;
        assert_eq!((job.whole, job.shareable()), (true, vec![]), "the first rows of every row: each member keeps its own best, in the order they come");
        drop((lake, job));
        let subquery = "SELECT k % 10 AS n, count(*) AS c FROM t WHERE v > (SELECT avg(v) FROM t) GROUP BY k % 10";
        let (lake, _, job) = job_over_t(subquery).await?;
        assert_eq!(job.shareable(), vec![0], "a subquery's answer read by the grouping: the subquery's own step alone");
        drop((lake, job));
        let top_k = "SELECT k % 10 AS n, count(*) AS c FROM t WHERE v > (SELECT avg(v) FROM t) GROUP BY k % 10 ORDER BY c DESC LIMIT 5";
        let (lake, _, job) = job_over_t(top_k).await?;
        assert!(!job.shareable().is_empty(), "a top K is in the last step: the steps below keep their shares");
        drop((lake, job));
        let nested = "SELECT k % 10 AS n, count(*) AS c FROM t WHERE v > (SELECT avg(v) FROM t WHERE k > (SELECT avg(k) FROM t)) GROUP BY k % 10";
        let (lake, _, job) = job_over_t(nested).await?;
        let reads = step_reads(&job.exchanges, &job.subqueries);
        let shareable = job.shareable();
        assert!(shareable.iter().all(|&k| reads[k].is_empty()), "a subquery within a subquery: only steps that read no step: {shareable:?}");
        drop((lake, job));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
