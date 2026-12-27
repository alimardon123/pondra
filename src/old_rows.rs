//! A changed table's old rows, left out where its rows are read (ADR-020, ADR-180). An `UPDATE` or a `DELETE` leaves a
//! row's old version in its file until a purge, so a read passes over every (`_row_id`, `_version`) that `{t}$deleted`
//! names. They are held as one sorted list and asked for row by row, by a filter beside the query's own: a join of them
//! moved every row of the table, with all its columns, to tell a few apart.
use crate::optimize::STANDS; // (the filter's name: `$stands(_row_id, _version)` is true of every row but the old ones)
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use crate::ledger::{ByteLru, Charged};
use std::sync::{Arc, Mutex};

/// Old rows by (`_row_id`, `_version`): sorted, and which ids can be among them.
pub(crate) struct OldRows {
    pub(crate) rows: Vec<(i64, i64)>,
    may: Vec<u64>, // (32 bits or more a row, each id's set: a row whose bit isn't is none of them)
}

/// A changed table's list as its reads keep it: every old row of the changes after commit `after` (the table's last purge) up to `to`,
/// the last one it holds. A commit's rows are all there once the next one's are, so a later read adds what came past `to`.
struct Listed {
    table: Which,
    after: u64,
    to: u64,
    old: Arc<OldRows>,
}

/// Which table a list is of: the changed one, and the commit its name is its own since (`TableMeta::begins`). Its `{t}$deleted` says less:
/// one made anew for the table a swap or a REFRESH gave the name to is as the one before it was.
pub(crate) type Which = (crate::store::Itself, u64);

/// The newest list each changed table's reads made, by the name of its `{t}$deleted`: made anew for every read, it cost a table of
/// a thousand rows longer than its own rows did. Charged to the lake, as its tails are (`query::TailsCell`).
pub struct Kept(Mutex<ByteLru<String, Listed>>);

impl Kept {
    /// `table`'s list of the changes after `after`, with the last one it holds, where a read as of commit `at` may take it.
    pub(crate) fn upto(&self, name: &str, table: &Which, after: u64, at: u64) -> Option<(u64, Arc<OldRows>)> {
        let mut kept = self.0.lock().unwrap();
        kept.get(name).filter(|k| k.table == *table && k.after == after && k.to <= at).map(|k| (k.to, k.old.clone()))
    }

    /// Keeps `old`, `table`'s of the changes after `after` up to `to`, unless what is kept is newer (a read of an earlier moment).
    pub(crate) fn put(&self, name: &str, table: Which, after: u64, to: u64, old: &Arc<OldRows>) {
        let bytes = old.rows.len() * size_of::<(i64, i64)>() + old.may.len() * size_of::<u64>() + name.len() + size_of::<(Listed, OldRows)>();
        let mut kept = self.0.lock().unwrap();
        if kept.peek(name).is_some_and(|k| k.table == table && (k.after, k.to) > (after, to)) {
            return;
        }
        let gone = kept.put(name.to_string(), Listed { table, after, to, old: old.clone() }, bytes);
        drop(kept);
        drop(gone); // (past the lock)
    }

    /// The list kept under `name`, whatever it holds.
    #[cfg(test)]
    pub(crate) fn newest(&self, name: &str) -> Option<Arc<OldRows>> { self.0.lock().unwrap().peek(name).map(|k| k.old.clone()) }
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "old_rows";
    const ABOUT: &'static str = "its changed tables' old rows, as reads leave them out: by table";

    fn make() -> Self { Kept(Mutex::new(ByteLru::new(64 << 20))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self) }
}

impl Charged for Kept {
    fn held(&self) -> usize { self.0.held() }
    fn give_back(&self, bytes: usize) -> usize { self.0.give_back(bytes) }
    fn gives_back(&self) -> bool { true }
}

impl Default for OldRows {
    fn default() -> OldRows { OldRows::of(vec![]) } // (`may` is never empty: `each` asks it of every row)
}

impl OldRows {
    /// Of `rows`, sorted.
    pub(crate) fn of(rows: Vec<(i64, i64)>) -> OldRows {
        debug_assert!(rows.is_sorted());
        let mut may = vec![0u64; words(rows.len())];
        mark(&mut may, &rows);
        OldRows { rows, may }
    }

    /// These and `more`, in any order. Those here stay as they lie, so a few more cost a copy of the list, not one made anew.
    pub(crate) fn and(&self, more: &[(i64, i64)]) -> OldRows {
        let mut rows = Vec::with_capacity(self.rows.len() + more.len());
        rows.extend_from_slice(&self.rows);
        rows.extend_from_slice(more);
        rows.sort(); // (runs in order already, one a change: `sort` joins them)
        if words(rows.len()) != self.may.len() {
            return OldRows::of(rows);
        }
        let mut may = self.may.clone();
        mark(&mut may, more);
        OldRows { rows, may }
    }

    /// Those of these ids.
    pub(crate) fn of_ids(&self, ids: std::ops::Range<i64>) -> impl Iterator<Item = (i64, i64)> + '_ {
        let from = self.rows.partition_point(|(id, _)| *id < ids.start);
        self.rows[from..].iter().take_while(move |(id, _)| *id < ids.end).copied()
    }

    /// Tells `found` the place of each of these rows that is an old one, in order. A NULL is no row's id.
    pub(crate) fn each(&self, ids: &dyn Array, versions: &dyn Array, mut found: impl FnMut(usize)) {
        let (ids, versions) = (ids.as_primitive::<Int64Type>(), versions.as_primitive::<Int64Type>());
        let nulls = ids.null_count() + versions.null_count() > 0;
        // (rows changed together stand together, in a file as in the list: each is sought from where the last one stood, while that is near)
        let (mut next, mut near) = (0, true);
        for (i, (id, version)) in ids.values().iter().zip(versions.values()).enumerate() {
            let (word, bit) = place(*id, self.may.len());
            if self.may[word] & bit == 0 {
                continue;
            }
            let row = (*id, *version);
            if self.rows.get(next) != Some(&row) {
                let at = if near { self.from(row, next) } else { self.rows.binary_search(&row).unwrap_or_else(|at| at) };
                (next, near) = (at, at.abs_diff(next) < 64);
                if self.rows.get(next) != Some(&row) {
                    continue; // (a newer version of a changed row: its old ones stand here)
                }
            }
            if !nulls || (ids.is_valid(i) && versions.is_valid(i)) {
                found(i);
            }
            next += 1;
        }
    }

    /// The place of the first old row that isn't before `row`: sought outwards from `near`, twice as far each time.
    fn from(&self, row: (i64, i64), near: usize) -> usize {
        let (rows, mut step) = (&self.rows[..], 1);
        let (mut low, mut high) = (near, near); // (every row before `low` is before it, none from `high` on)
        if rows.get(near).is_some_and(|r| *r < row) {
            while high < rows.len() && rows[high] < row {
                (low, high) = (high + 1, (high + 1 + step).min(rows.len()));
                step *= 2;
            }
        } else {
            while low > 0 && rows[low - 1] >= row {
                (low, high) = ((low - 1).saturating_sub(step), low - 1);
                step *= 2;
            }
        }
        low + rows[low..high].partition_point(|r| *r < row)
    }
}

/// The words that hold `rows` ids' bits: a power of two (`place`).
fn words(rows: usize) -> usize { rows.div_ceil(2).next_power_of_two() }

/// Sets the bit of each of these rows' ids.
fn mark(may: &mut [u64], rows: &[(i64, i64)]) {
    for (id, _) in rows {
        let (word, bit) = place(*id, may.len());
        may[word] |= bit;
    }
}

/// An id's bit among `words` words (a power of two): ids that follow one another have bits that do, so a file's rows
/// read the bits in order. The block an id is of (its upper half, `sys::Ids`) moves its rows' bits apart from another's.
fn place(id: i64, words: usize) -> (usize, u64) {
    let id = id as u64;
    let h = id.wrapping_add((id >> 32).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    ((h >> 6) as usize & (words - 1), 1 << (h & 63))
}

/// The condition that leaves `old` out of a table's rows. `of` names the list in the plan: the table, and the commits
/// whose old rows it holds.
pub(crate) fn stands(old: Arc<OldRows>, of: String) -> Expr {
    use datafusion::prelude::{col, lit};
    let types = vec![DataType::Int64, DataType::Int64, DataType::Utf8];
    let f = ScalarUDF::from(Stands { old, signature: Signature::exact(types, Volatility::Immutable) });
    f.call(vec![col(crate::text::ROW_ID), col(crate::text::VERSION), lit(of)])
}

struct Stands {
    old: Arc<OldRows>,
    signature: Signature,
}

// (told apart by the list each holds, where it is: a plan compares and hashes its functions many times, a list can be long)
impl PartialEq for Stands {
    fn eq(&self, o: &Self) -> bool { Arc::ptr_eq(&self.old, &o.old) }
}
impl Eq for Stands {}
impl std::hash::Hash for Stands {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { Arc::as_ptr(&self.old).hash(h) }
}
impl std::fmt::Debug for Stands {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Stands({} old rows)", self.old.rows.len()) }
}

impl ScalarUDFImpl for Stands {
    fn name(&self) -> &str { STANDS }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [ids, versions, ..] = &args.args[..] else { return exec_err!("{STANDS} takes a row's id and its version") };
        let (ids, versions): (ArrayRef, ArrayRef) = (ids.to_array(args.number_rows)?, versions.to_array(args.number_rows)?);
        let mut kept: Option<BooleanBufferBuilder> = None; // (made at the first old row: most batches have none)
        self.old.each(ids.as_ref(), versions.as_ref(), |i| {
            let kept = kept.get_or_insert_with(|| {
                let mut every = BooleanBufferBuilder::new(ids.len());
                every.append_n(ids.len(), true);
                every
            });
            kept.set_bit(i, false);
        });
        Ok(match kept {
            Some(mut kept) => ColumnarValue::Array(Arc::new(BooleanArray::from(kept.finish()))),
            None => ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    /// Every old row is found and no other, whatever order the rows come in: against a set of the pairs, over rows that
    /// run on, rows in any order, several versions of one id, several blocks and NULLs.
    #[test]
    fn every_old_row_is_found_and_no_other() {
        let mut seed = 7u64;
        let mut draw = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        for round in 0..200 {
            let (blocks, span) = (1 + draw(3) as i64, 1 + draw(5_000) as i64);
            let mut old: Vec<(i64, i64)> = (0..draw(700)).map(|_| (((1 + draw(blocks as u64) as i64) << 32) + draw(span as u64) as i64, 1 + draw(4) as i64)).collect();
            old.sort_unstable();
            old.dedup();
            let set: std::collections::HashSet<(i64, i64)> = old.iter().copied().collect();
            let first = (1 + draw(blocks as u64) as i64) << 32;
            let one = (round % 3 == 0).then(|| 1 + draw(4) as i64); // (a file's rows: ids that run on, of one version)
            let null = round % 5 == 4;
            let (ids, versions): (Vec<Option<i64>>, Vec<Option<i64>>) = (0..draw(3_000) as i64)
                .map(|i| {
                    let (id, v) = match one {
                        Some(v) => (first + i, v),
                        None => (((1 + draw(blocks as u64) as i64) << 32) + draw(span as u64) as i64, 1 + draw(4) as i64),
                    };
                    ((!null || draw(9) > 0).then_some(id), (!null || draw(9) > 0).then_some(v))
                })
                .unzip();
            let held: Vec<usize> = (0..ids.len()).filter(|&i| ids[i].zip(versions[i]).is_some_and(|row| set.contains(&row))).collect();
            let old = OldRows::of(old);
            let mut found = vec![];
            old.each(&Int64Array::from(ids), &Int64Array::from(versions), |i| found.push(i));
            assert_eq!(found, held, "round {round}");
            let some = first + draw(span as u64) as i64..first + draw(span as u64) as i64;
            assert_eq!(old.of_ids(some.clone()).collect::<Vec<_>>(), old.rows.iter().copied().filter(|(id, _)| some.contains(id)).collect::<Vec<_>>());
        }
    }

    /// A list added to, a few rows or many at a time and in any order, is the one made of all of them at once.
    #[test]
    fn a_list_added_to_is_the_list_of_all() {
        let mut seed = 11u64;
        let mut draw = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        for round in 0..100 {
            let (mut list, mut all) = (OldRows::default(), vec![]);
            for _ in 0..1 + draw(12) {
                let most = [1, 5, 900][draw(3) as usize];
                let more: Vec<(i64, i64)> = (0..1 + draw(most)).map(|_| (((1 + draw(3) as i64) << 32) + draw(4_000) as i64, draw(9) as i64)).collect();
                all.extend_from_slice(&more);
                list = list.and(&more);
            }
            all.sort();
            let whole = OldRows::of(all);
            assert!(list.rows == whole.rows && list.may == whole.may, "round {round}");
        }
    }
}
