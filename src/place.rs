//! Key-range placement (step 11, J7): which of a job's alike members works which of its keys. A job's key hash space is
//! cut into `SLOTS` slots, a key's range, and each slot goes to the member that scores highest for it (rendezvous
//! hashing over the job, the slot and the member's name). A member that joins takes about 1/n of the slots, each from
//! the member that held it, and one that leaves hands on only its own: a change of members moves one share, where the
//! modulo that shards used (`runs_shard`) moved nearly every key.
//!
//! Every member deals the same from the same members: the scores are FNV and splitmix, the same in every build and on
//! every machine, and a row's key hash is DataFusion's fixed-seed one (`create_hashes`), the same on every 64-bit
//! member of one release (x86-64 and arm64 alike), which is all `Members::alike` holds.
//!
//! The exchange takes a `Ranges` as a partitioning (`owners`, `split`: one member a row), so a job's rows go by key to
//! the member that owns the key (J8).

use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::common::hash_utils::create_hashes;
use datafusion::common::{exec_err, Result};
use datafusion::physical_plan::repartition::REPARTITION_RANDOM_STATE;

/// The slots a job's keys are dealt in: enough that each member's share is within a few per cent of 1/n for the members
/// a lake runs, few enough that dealing them (a score per slot and member) takes well under a millisecond.
pub const SLOTS: usize = 1 << SLOT_BITS;
const SLOT_BITS: u32 = 12;

/// A job's keys dealt over its alike members.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ranges {
    members: Vec<String>, // sorted, once each: a member's index means the same member on every member
    slots: Box<[u32]>,    // each slot's member, by index
}

impl Ranges {
    /// Job `job`'s keys dealt over `members` (the live alike ones: `Members::alike(nodes())`), given in any order, named
    /// as they name each other. Err with no member.
    pub fn of(job: &str, members: &[String]) -> Result<Ranges> {
        let mut members = members.to_vec();
        members.sort_unstable();
        members.dedup();
        if members.is_empty() {
            return exec_err!("no member to place {job}'s keys on");
        }
        let job = mix(crate::text::fnv(job.as_bytes()));
        let named: Vec<u64> = members.iter().map(|m| mix(crate::text::fnv(m.as_bytes()))).collect();
        let slots = (0..SLOTS as u64)
            .map(|slot| {
                let at = mix(job ^ mix(slot));
                // (the highest score; two that meet go to the first by name, as `members` is sorted on every member)
                let (mut best, mut top) = (0, mix(at ^ named[0]));
                for (i, n) in named.iter().enumerate().skip(1) {
                    let score = mix(at ^ n);
                    if score > top {
                        (best, top) = (i as u32, score);
                    }
                }
                best
            })
            .collect();
        Ok(Ranges { members, slots })
    }

    /// The members, sorted: what an owner's index names.
    pub fn members(&self) -> &[String] { &self.members }

    /// The member (an index into `members`) that owns the key whose hash is `hash` (as `owners` hashes a row's key).
    pub fn owner_of(&self, hash: u64) -> u32 { self.slots[(mix(hash) >> (64 - SLOT_BITS)) as usize] }

    /// Each row's member (an index into `members`) by its key, the columns `keys` of `batch` (a join's key, a task's
    /// shard column): the exchange's partitioning. A null key is placed as any other value is.
    pub fn owners(&self, batch: &RecordBatch, keys: &[usize]) -> Result<Vec<u32>> {
        let columns: Vec<ArrayRef> = keys.iter().map(|k| batch.column(*k).clone()).collect();
        Ok(hashes(&columns)?.into_iter().map(|h| self.owner_of(h)).collect())
    }

    /// `batch`'s rows by member, `keys` as in `owners`: part i holds members[i]'s rows, in the order they came (an empty
    /// part for a member that owns none of them).
    pub fn split(&self, batch: &RecordBatch, keys: &[usize]) -> Result<Vec<RecordBatch>> {
        let owners = self.owners(batch, keys)?;
        let mut rows: Vec<Vec<u32>> = vec![vec![]; self.members.len()];
        for (row, owner) in owners.into_iter().enumerate() {
            rows[owner as usize].push(row as u32);
        }
        rows.into_iter().map(|r| Ok(take_record_batch(batch, &UInt32Array::from(r))?)).collect()
    }
}

/// The member of `nodes` (the live members, as every member sees them: all of them, not only `alike`, which is relative to
/// the asking member's release) that runs shard `s` of job `job`: the shard number is its key, dealt by range
/// (`Ranges`). None with no member.
pub fn shard_owner<'a>(job: &str, nodes: &'a [String], s: u32) -> Option<&'a str> {
    let ranges = Ranges::of(job, nodes).ok()?;
    let owner = &ranges.members()[ranges.owner_of(crate::text::fnv(&s.to_le_bytes())) as usize];
    nodes.iter().find(|n| *n == owner).map(String::as_str)
}

/// Shard `s` of job `job` (a task's shard, a feed's partition) runs on this member: its owner by key range over the live
/// members (`shard_owner`), so a join or a leave moves only about one share of a job's shards, where the modulo this
/// replaced moved nearly all.
pub fn runs_shard(members: &dyn crate::members::Members, job: &str, s: u32) -> bool { shard_owner(job, &members.nodes(), s).is_some_and(|n| n == members.me()) }

/// Each row's key hash, its key the columns `keys`: the repartition's own hash, fixed, so every member agrees, and an
/// exchange hashes a row once for both its member (`Ranges::owner_of`) and its partition there (the hash modulo the
/// partitions, as DataFusion's own repartition puts it and the operators above it expect).
pub fn hashes(keys: &[ArrayRef]) -> Result<Vec<u64>> {
    let mut hashes = vec![0; keys.first().map_or(0, |k| k.len())];
    create_hashes(keys, REPARTITION_RANDOM_STATE.random_state(), &mut hashes)?;
    Ok(hashes)
}

/// splitmix64's finish: every bit of `x` moves every bit of the answer.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use std::sync::Arc;

    fn named(n: usize) -> Vec<String> { (1..=n).map(|i| format!("10.0.0.{i}:7000")).collect() }

    // (keys 0..rows, and each key's text, a null every 97th: two columns a job may key by, alone or together)
    fn rows(from: i64, rows: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let k: Int64Array = (from..from + rows).map(|i| (i % 97 != 0).then_some(i)).collect();
        let s: StringArray = (from..from + rows).map(|i| Some(format!("key {i}"))).collect();
        RecordBatch::try_new(schema, vec![Arc::new(k), Arc::new(s)]).unwrap()
    }

    // (slots held by each member, by name)
    fn shares(r: &Ranges) -> Vec<usize> { (0..r.members().len() as u32).map(|m| r.slots.iter().filter(|s| **s == m).count()).collect() }

    #[test]
    fn every_key_has_one_owner() {
        let r = Ranges::of("v_orders", &named(3)).unwrap();
        let b = rows(0, 30_000);
        for keys in [&[0][..], &[1], &[0, 1]] {
            let owners = r.owners(&b, keys).unwrap();
            assert_eq!(owners.len(), b.num_rows());
            assert!(owners.iter().all(|o| (*o as usize) < 3));
            // (each member's share of the keys is near a third)
            for m in 0..3 {
                let got = owners.iter().filter(|o| **o == m).count() as f64 / b.num_rows() as f64;
                assert!((0.28..0.39).contains(&got), "member {m} owns {got} of the keys by {keys:?}");
            }
            // (split: every row once, at its owner, in the order it came)
            let parts = r.split(&b, keys).unwrap();
            assert_eq!(parts.len(), 3);
            assert_eq!(parts.iter().map(|p| p.num_rows()).sum::<usize>(), b.num_rows());
            for (m, p) in parts.iter().enumerate() {
                assert!(r.owners(p, keys).unwrap().iter().all(|o| *o as usize == m));
                let s = p.column(1).as_string::<i32>();
                let at: Vec<i64> = (0..s.len()).map(|i| s.value(i)[4..].parse().unwrap()).collect();
                assert!(at.windows(2).all(|w| w[0] < w[1]));
            }
        }
        // (a null key has its owner, the same each time)
        let nulls = r.owners(&b, &[0]).unwrap();
        let k = b.column(0).as_primitive::<Int64Type>();
        let of_null: Vec<u32> = (0..k.len()).filter(|i| k.is_null(*i)).map(|i| nulls[i]).collect();
        assert!(of_null.len() > 300 && of_null.iter().all(|o| *o == of_null[0]));
        // (a member alone owns every key)
        assert!(Ranges::of("v_orders", &named(1)).unwrap().owners(&b, &[0]).unwrap().iter().all(|o| *o == 0));
        assert!(Ranges::of("v_orders", &[]).is_err());
    }

    #[test]
    fn a_fourth_member_moves_one_share() {
        let three = Ranges::of("v_orders", &named(3)).unwrap();
        let four = Ranges::of("v_orders", &named(4)).unwrap();
        let holder = |r: &Ranges, s: usize| r.members()[r.slots[s] as usize].clone();
        let moved: Vec<usize> = (0..SLOTS).filter(|s| holder(&three, *s) != holder(&four, *s)).collect();
        assert!(moved.len() <= SLOTS * 30 / 100, "{} of {SLOTS} slots moved", moved.len());
        assert!(moved.len() >= SLOTS * 20 / 100, "the fourth member took only {} of {SLOTS} slots", moved.len());
        assert!(moved.iter().all(|s| holder(&four, *s) == named(4)[3]), "a slot moved between the three that stayed");
        // (and one that leaves hands on its own slots alone)
        let left: Vec<String> = named(4).into_iter().filter(|m| *m != named(4)[1]).collect();
        let three_left = Ranges::of("v_orders", &left).unwrap();
        assert!((0..SLOTS).all(|s| holder(&four, s) == named(4)[1] || holder(&four, s) == holder(&three_left, s)));
        // (shares stay even, and each job is dealt its own way)
        assert!(shares(&four).iter().all(|n| (SLOTS * 21 / 100..SLOTS * 29 / 100).contains(n)), "{:?}", shares(&four));
        assert_ne!(four.slots, Ranges::of("v_lines", &named(4)).unwrap().slots);
    }

    #[test]
    fn every_member_deals_the_same() {
        // (each member names the others in its own order, once or twice: the same deal, the same owners)
        let mut seen = named(5);
        let r = Ranges::of("t_feed", &seen).unwrap();
        seen.reverse();
        seen.push(seen[2].clone());
        assert_eq!(Ranges::of("t_feed", &seen).unwrap(), r);
        // (the deal is pinned: FNV and splitmix, not a random state, so a build or a machine can't change it)
        assert_eq!(&r.slots[..8], &[2, 1, 4, 0, 0, 4, 2, 2]);
        // (and so is a key's hash, as an owner is only as stable as it: DataFusion's fixed repartition hash, foldhash's
        // fixed state, the same on x86-64 and arm64. A target feature or a DataFusion that hashes otherwise fails here,
        // not by members of one release dealing a key two ways)
        let (k, s): (ArrayRef, ArrayRef) = (Arc::new(Int64Array::from(vec![Some(42), None])), Arc::new(StringArray::from(vec![Some("key 42"), None])));
        assert_eq!(hashes(&[k.clone()]).unwrap(), [0xed5b_5072_6db8_abda, 0]);
        assert_eq!(hashes(&[s.clone()]).unwrap(), [0x2abb_c2aa_c252_e904, 0]);
        assert_eq!(hashes(&[k, s]).unwrap(), [0x1a7e_7320_83b4_b457, 0]);
        // (a key's owner is the same in any batch that holds it)
        let whole = r.owners(&rows(0, 10_000), &[0, 1]).unwrap();
        let parts: Vec<u32> = (0..10).flat_map(|i| r.owners(&rows(i * 1000, 1000), &[0, 1]).unwrap()).collect();
        assert_eq!(whole, parts);
    }

    /// Every shard of a job has exactly one owner among the live members, and every member names the same one.
    #[test]
    fn a_shard_has_one_owner() {
        let nodes: Vec<String> = ["10.0.0.1:7070", "10.0.0.2:7070", "10.0.0.3:7070"].map(String::from).to_vec();
        let mut reversed = nodes.clone();
        reversed.reverse();
        let mut each = [0; 3];
        for s in 0..64 {
            let owner = shard_owner("task:t", &nodes, s).expect("an owner");
            assert_eq!(Some(owner), shard_owner("task:t", &reversed, s), "the same owner in any order");
            each[nodes.iter().position(|n| n == owner).unwrap()] += 1;
        }
        assert!(each.iter().all(|&n| n > 0), "every member runs some shards: {each:?}");
        assert_eq!(shard_owner("task:t", &[], 0), None);
    }

    /// A fourth member takes about a quarter of a job's shards, each from the member that ran it; the rest stay where
    /// they ran (a modulo moved about three quarters).
    #[test]
    fn a_fourth_node_moves_a_share() {
        let three: Vec<String> = ["10.0.0.1:7070", "10.0.0.2:7070", "10.0.0.3:7070"].map(String::from).to_vec();
        let mut four = three.clone();
        four.push("10.0.0.4:7070".to_string());
        let shards = 256;
        let moved = (0..shards).filter(|&s| shard_owner("feed:v", &three, s) != shard_owner("feed:v", &four, s)).count();
        let modulo = (0..shards as usize).filter(|&s| s % 3 != s % 4).count();
        assert!(moved * 100 <= shards as usize * 35, "{moved} of {shards} shards moved");
        assert!(moved < modulo, "{moved} moved, a modulo moves {modulo}");
        for s in 0..shards {
            let (before, after) = (shard_owner("feed:v", &three, s).unwrap(), shard_owner("feed:v", &four, s).unwrap());
            assert!(before == after || after == "10.0.0.4:7070", "shard {s} moved from {before} to {after}, not to the new member");
        }
    }
}
