//! Hot keys in a shuffled join: a partition too big for one node is shared out.
//!
//! A join shuffled by its key sends every row of a key to one node, so a key that holds much of
//! a table is one node's work while the others wait (`pondra_shuffle_skew`). Once both sides of
//! such a join have been hashed, the coordinator knows how big every node's partition of it is
//! (each node reports what it sent where). A partition much bigger than the average is shared
//! out: its rows on one side stay on the node that hashed them — each node joins its own share —
//! and its rows on the other side go to every node, so every row still meets every row it
//! matches, once. (Spark's adaptive skew join, without a driver.)
//!
//! Only where that is right: an inner join may share out either side, a left, semi or anti join
//! only its left side (the one it keeps), a right one its right; and nothing above the join in
//! its step may need a key's rows on one node — an aggregation by its key, another join on it.
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::ExecutionPlan;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// A shuffled join that may share out a partition: its exchanges (left, right), those of them
/// whose rows may be split, and the step it runs in.
pub struct Join {
    pub sides: [usize; 2],
    pub split: Vec<usize>,
    pub step: usize,
}

/// A partition shared out: on `exchange`'s side, node `node`'s partition `part` stays where it
/// was hashed (each node joins its own share of it); on `with`'s side, every node gets all of it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Split {
    pub exchange: usize,
    pub with: usize,
    pub node: usize,
    pub part: usize,
}

/// Partitions bigger than this (and than twice the average) are shared out (`PONDRA_SKEW_MB`, 64).
fn skew_bytes() -> u64 { crate::env::value::<u64>("PONDRA_SKEW_MB") << 20 }

/// The joins below `region` (what the nodes run: the plan below the coordinator's gather) a
/// shuffle may share out partitions of. `exchange(p)`: which exchange `p` is, if it is one, and
/// whether its rows may be split (a hash exchange, not an `own` one).
pub fn joins(region: &Arc<dyn ExecutionPlan>, exchange: &dyn Fn(&Arc<dyn ExecutionPlan>) -> Option<(usize, bool)>, last: usize) -> Vec<Join> {
    type Ex<'a> = &'a dyn Fn(&Arc<dyn ExecutionPlan>) -> Option<(usize, bool)>;
    fn walk(p: &Arc<dyn ExecutionPlan>, above: &mut Vec<Arc<dyn ExecutionPlan>>, exchange: Ex, last: usize, out: &mut Vec<Join>) {
        let side = |c: &Arc<dyn ExecutionPlan>| exchange(c).filter(|x| x.1).map(|x| x.0);
        if let Some(j) = p.downcast_ref::<HashJoinExec>() {
            if let (Some(l), Some(r)) = (side(j.left()), side(j.right())) {
                use datafusion::common::JoinType::*;
                // What uses its rows in its step, up to the next exchange (whose step it runs
                // in) or the coordinator: none of it may need a key's rows on one node.
                let (mut step, mut loose) = (last, true);
                for a in above.iter().rev() {
                    if let Some((k, _)) = exchange(a) {
                        step = k;
                        break;
                    }
                    loose &= !keyed(a);
                }
                let split = match j.join_type() {
                    _ if j.null_aware => vec![],
                    Inner => vec![l, r],
                    Left | LeftSemi | LeftAnti | LeftMark => vec![l],
                    Right | RightSemi | RightAnti | RightMark => vec![r],
                    _ => vec![],
                };
                if loose && !split.is_empty() {
                    out.push(Join { sides: [l, r], split, step });
                }
            }
        }
        above.push(p.clone());
        for c in p.children() {
            walk(c, above, exchange, last, out);
        }
        above.pop();
    }
    let mut out = vec![];
    walk(region, &mut vec![], exchange, last, &mut out);
    out
}

/// Whether an operator needs every row of a key on one node (as its input was hashed).
fn keyed(p: &Arc<dyn ExecutionPlan>) -> bool {
    let line = datafusion::physical_plan::displayable(p.as_ref()).one_line().to_string();
    match p.name() {
        "AggregateExec" => !line.contains("mode=Partial,"),
        "HashJoinExec" | "AsOfJoinExec" => line.contains("mode=Partitioned,"),
        "SortMergeJoinExec" | "SortMergeJoin" | "SymmetricHashJoinExec" | "InterleaveExec" | "BoundedWindowAggExec" | "WindowAggExec" => true,
        "FirstRowsExec" => line.contains(": each "),
        "CountsExec" | "PartitionedTopKExec" => true, // (EXCEPT ALL and INTERSECT ALL count a row's copies on both sides: `set_all`)
        _ => false,
    }
}

/// A shuffled join gone broadcast after all (redesign step 11, piece 11.7): what came out of the steps below says one
/// side is small. Its `stays` side doesn't move: each node joins the rows it hashed itself, of every partition. Its
/// `goes` side goes whole to every node.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Broadcast {
    pub stays: usize,
    pub goes: usize,
}

/// What a step's joins make of what the steps below them sent: those that go broadcast after all, and the hot
/// partitions of the others, shared out.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Adapt {
    pub broadcasts: Vec<Broadcast>,
    pub splits: Vec<Split>,
    /// The merged build keys of the joins whose probe side this step runs, by the probe's exchange: their join filters
    /// across nodes (`join_filters`, step 11.8; set by the run, which merged them, not by `adapt`).
    pub filters: Vec<(usize, crate::join_filters::Sent)>,
}

/// A side under this in all may go whole to every node after all (`PONDRA_BROADCAST_MB`, 64; 0 never), as at plan time.
pub fn broadcast_bytes() -> u64 { crate::env::value::<u64>("PONDRA_BROADCAST_MB") << 20 }

/// What step `step`'s joins do with what the steps below them sent (`sizes[exchange][from][to][part]`, the bytes each
/// node hashed to each node's partition). A join may go whole only while its pieces are with the members that made them
/// (`on_members`): a side nobody takes across then never moves. In the store, every side is read from there anyway.
pub fn adapt(joins: &[Join], step: usize, sizes: &std::collections::HashMap<usize, Vec<Vec<Vec<u64>>>>, on_members: bool) -> Adapt {
    let mut out = Adapt::default();
    for j in joins.iter().filter(|j| j.step == step) {
        let (Some(l), Some(r)) = (sizes.get(&j.sides[0]), sizes.get(&j.sides[1])) else { continue };
        match broadcast(j, [l, r], if on_members { broadcast_bytes() } else { 0 }) {
            Some(w) => out.broadcasts.push(w),
            None => out.splits.extend(hot(j, l, r)),
        }
    }
    out
}

/// Whether join `j`, its sides having sent `sizes` (left, right), goes broadcast after all, a side under `cap` bytes in
/// all allowed to go whole to every node. The small side goes where the join lets the other stay (`Join::split`), and
/// when moving it whole moves at most half what the shuffle would: S × (n − 1) against (S + B) × (n − 1) / n, so
/// B ≥ (2n − 1) × S. (Seam 2's per-link byte term would weigh in here: it is 0 today.)
fn broadcast(j: &Join, sizes: [&Vec<Vec<Vec<u64>>>; 2], cap: u64) -> Option<Broadcast> {
    let n = sizes[0].len() as u64;
    let total = |s: &Vec<Vec<Vec<u64>>>| s.iter().flatten().flatten().sum::<u64>();
    let (l, r) = (total(sizes[0]), total(sizes[1]));
    let (stays, goes, big, small) = if l >= r { (j.sides[0], j.sides[1], l, r) } else { (j.sides[1], j.sides[0], r, l) };
    (n >= 2 && small <= cap && big > 0 && big >= (2 * n - 1) * small && j.split.contains(&stays)).then_some(Broadcast { stays, goes })
}

/// The partitions of join `j` to share out, its sides having sent `l` and `r`.
fn hot(j: &Join, l: &[Vec<Vec<u64>>], r: &[Vec<Vec<u64>>]) -> Vec<Split> {
    let mut out = vec![];
    // bytes arriving at (node, part), per side
    let into = |s: &[Vec<Vec<u64>>], to: usize, part: usize| s.iter().map(|from| from.get(to).and_then(|t| t.get(part)).copied().unwrap_or(0)).sum::<u64>();
    let (nodes, parts) = (l.first().map_or(0, |f| f.len()), l.first().and_then(|f| f.first()).map_or(0, |t| t.len()));
    let cells: Vec<(usize, usize, u64, u64)> = (0..nodes).flat_map(|to| (0..parts).map(move |p| (to, p))).map(|(to, p)| (to, p, into(l, to, p), into(r, to, p))).collect();
    let mean = cells.iter().map(|c| c.2 + c.3).sum::<u64>() / cells.len().max(1) as u64;
    for (node, part, lb, rb) in cells {
        if lb + rb <= skew_bytes().max(2 * mean) {
            continue;
        }
        // Share out the bigger side where the join allows it; the other goes to every node.
        let (big, small) = if lb >= rb { (j.sides[0], j.sides[1]) } else { (j.sides[1], j.sides[0]) };
        let (exchange, with) = if j.split.contains(&big) { (big, small) } else { (small, big) };
        if j.split.contains(&exchange) {
            out.push(Split { exchange, with, node, part });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes per sender, receiver and partition: `n` members, two partitions each, `each` bytes in every cell.
    fn sent(n: usize, each: u64) -> Vec<Vec<Vec<u64>>> {
        vec![vec![vec![each; 2]; n]; n]
    }

    #[test]
    fn a_join_goes_broadcast_after_all_when_one_side_came_out_small_and_the_other_may_stay() {
        let inner = Join { sides: [0, 1], split: vec![0, 1], step: 2 };
        let (big, small) = (sent(3, 1000), sent(3, 10));
        // The small side goes, whichever side it is; the big one stays.
        assert_eq!(broadcast(&inner, [&big, &small], 1 << 20), Some(Broadcast { stays: 0, goes: 1 }));
        assert_eq!(broadcast(&inner, [&small, &big], 1 << 20), Some(Broadcast { stays: 1, goes: 0 }));
        // Over the cap, or with the cap at 0 (never), it doesn't.
        assert_eq!(broadcast(&inner, [&big, &small], 179), None, "the small side sent 180 bytes in all");
        assert_eq!(broadcast(&inner, [&big, &small], 180), Some(Broadcast { stays: 0, goes: 1 }));
        assert_eq!(broadcast(&inner, [&big, &small], 0), None);
        // Only where moving it whole moves at most half what the shuffle would: B >= (2n - 1) x S.
        assert_eq!(broadcast(&inner, [&sent(3, 50), &sent(3, 10)], 1 << 20), Some(Broadcast { stays: 0, goes: 1 }), "5 x the small side, n = 3");
        assert_eq!(broadcast(&inner, [&sent(3, 49), &sent(3, 10)], 1 << 20), None);
        // A left join keeps its left side: only that may stay, so a small left side can't go.
        let left = Join { sides: [0, 1], split: vec![0], step: 2 };
        assert_eq!(broadcast(&left, [&big, &small], 1 << 20), Some(Broadcast { stays: 0, goes: 1 }));
        assert_eq!(broadcast(&left, [&small, &big], 1 << 20), None);
        // One member: nothing to save.
        assert_eq!(broadcast(&inner, [&sent(1, 1000), &sent(1, 10)], 1 << 20), None);
        // Nothing on either side: nothing to save either.
        assert_eq!(broadcast(&inner, [&sent(3, 0), &sent(3, 0)], 1 << 20), None);
    }

    #[test]
    fn a_step_s_joins_go_whole_only_with_their_pieces_on_the_members() {
        let joins = [Join { sides: [0, 1], split: vec![0, 1], step: 2 }];
        let sizes = std::collections::HashMap::from([(0, sent(3, 1000)), (1, sent(3, 10))]);
        assert_eq!(adapt(&joins, 2, &sizes, true).broadcasts, vec![Broadcast { stays: 0, goes: 1 }]);
        assert_eq!(adapt(&joins, 2, &sizes, false), Adapt::default(), "in the store, every side is read from there anyway");
        assert_eq!(adapt(&joins, 1, &sizes, true), Adapt::default(), "another step's join");
    }
}
