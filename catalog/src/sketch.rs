//! What the planner knows of a column without keeping its values: how many different values it holds, and its range.
//! The count is a HyperLogLog sketch per column (256 one-byte registers, about 6% off), made as each file is written and
//! merged into its table's as the leader commits the file; a change's rows tell theirs as they are joined (`statistics`).
//! The join order (`optimize::JoinOrder`) divides by it: a join on a key with few values multiplies rows, one on a key
//! with many doesn't. A column's range bounded that before, which says nothing about a string, and little about a key
//! spread over a wide range.
//! The registers come from `hashes::value_hashes` and `hll_registers`' rule (format 1 of `FORMAT`), the same on every build.
#[cfg(feature = "lake")]
use crate::store::{DataFile, TableMeta};
use base64::Engine;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::Accumulator;
use std::collections::BTreeMap;

const P: u32 = 8; // 2^8 registers
const M: usize = 1 << P;

/// The hash and rule every register of a sketch was made with, its text's first byte. 1 is `hashes::value_hashes` with
/// `hll_registers`' rule, the same on every build. A text of the registers alone (M bytes) is format 0: DataFusion's foldhash
/// with the classic estimator, which differed between its versions. A change to the hash or the rule is a new byte, never
/// an edit of this one's.
/// A merge of format 0 and format 1 is the max of the registers, kept as format 0: an HLL of |old| + |new|, high by the
/// overlap, at most 2×. A format-0 table stays format 0 until its sketch is cleared (ddl.rs `own.sketch.clear()`).
/// An older node reads a format-1 text as no sketch, and an older leader that commits a file into a format-1 table writes
/// that file's sketch over the table's, so the count is low until more files come. A sketch only steers the planner, never
/// an answer, so there is no lake format raise.
const FORMAT: u8 = 1;

/// Can a column of this type be a join key (whole numbers, strings, dates, decimals)?
fn joins(t: &DataType) -> bool { t.is_integer() || matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Date32 | DataType::Date64 | DataType::Decimal128(..)) }

/// A sketch of each of the first 32 columns that can be a join key (whole numbers, strings, dates,
/// decimals), made a batch at a time as a file is written (`tier::Encoding`).
pub struct Sketches(Vec<(usize, String, [u8; M])>);

impl Sketches {
    pub fn new(schema: &Schema) -> Self {
        let columns = schema.fields().iter().enumerate().take(32).filter(|(_, f)| joins(f.data_type()) && !crate::text::NAMES.contains(&f.name().as_str()));
        Sketches(columns.map(|(i, f)| (i, f.name().clone(), [0u8; M])).collect())
    }

    pub fn add(&mut self, b: &RecordBatch) {
        let mut hashes = vec![]; // (one buffer for the batch's columns)
        for (i, _, regs) in &mut self.0 {
            let c = b.column(*i);
            if crate::hashes::value_hashes(c.as_ref(), &mut hashes).is_err() {
                continue;
            }
            // (a null counts for nothing: its hash is NULL_HASH, which a value's is but once in 2^64. A column with none is read
            // without a look at each row)
            match c.logical_null_count() {
                0 => hashes.iter().for_each(|&h| crate::hll_registers::add(regs, h)),
                _ => hashes.iter().filter(|&&h| h != crate::hashes::NULL_HASH).for_each(|&h| crate::hll_registers::add(regs, h)),
            }
        }
    }

    /// With `other`'s, of more rows of the same columns.
    pub fn merge(&mut self, other: Sketches) {
        for ((_, _, regs), (_, _, more)) in self.0.iter_mut().zip(other.0) {
            regs.iter_mut().zip(more).for_each(|(r, m)| *r = m.max(*r));
        }
    }

    /// Each sketched column's index and how many different values its registers count.
    pub fn counts(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        self.0.iter().map(|(i, _, regs)| (*i, crate::hll_registers::count(regs)))
    }

    pub fn done(self) -> BTreeMap<String, String> { self.0.into_iter().map(|(_, name, regs)| (name, text(FORMAT, &regs))).collect() }
}

/// The text of `regs` made with `format`: format 0 is the registers alone, any other format leads with its byte.
fn text(format: u8, regs: &[u8]) -> String {
    let bytes: Vec<u8> = if format == 0 { regs.to_vec() } else { std::iter::once(format).chain(regs.iter().copied()).collect() };
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// A sketch's registers and the format they were made with: M bytes are format 0, M + 1 bytes led by `FORMAT` are that
/// format. None for anything else, and for a register past the largest either format makes (a planner's read never panics).
fn registers(text: &str) -> Option<(u8, Vec<u8>)> {
    let bytes = base64::engine::general_purpose::STANDARD.decode(text).ok()?;
    let (format, regs) = match bytes.len() {
        M => (0, bytes),
        n if n == M + 1 && bytes[0] == FORMAT => (FORMAT, bytes[1..].to_vec()),
        _ => return None,
    };
    regs.iter().all(|&r| r <= crate::hll_registers::max_rho(P as usize)).then_some((format, regs))
}

/// Fold new files' sketches into their table's (the files keep none: a table's entry lists up
/// to 128 files, and each would carry a sketch of every column).
#[cfg(feature = "lake")]
pub fn add(meta: &mut TableMeta, files: &mut [DataFile]) {
    for f in files {
        for (column, sketch) in std::mem::take(&mut f.sketch) {
            let Some((format, new)) = registers(&sketch) else { continue };
            // (merged, not replaced: dropping the table's sketch would count only the new files; in the older format, so 1 means `value_hashes`)
            let merged = match meta.sketch.get(&column).and_then(|s| registers(s)) {
                Some((old_format, old)) => text(format.min(old_format), &old.iter().zip(&new).map(|(a, b)| *a.max(b)).collect::<Vec<u8>>()),
                None => text(format, &new),
            };
            meta.sketch.insert(column, merged);
        }
    }
}

/// About how many different values the sketch has seen, in either format.
pub fn estimate(text: &str) -> Option<u64> {
    registers(text).map(|(_, r)| crate::hll_registers::count(&r))
}

/// How many values a range could hold, for the types that count in whole numbers: an upper bound
/// on a column's distinct values, which is what the size of a join on it turns on. None where a
/// range says nothing about that — floats, strings, timestamps.
pub fn span(lo: &ScalarValue, hi: &ScalarValue) -> Option<u64> {
    // (dates as the days they are: a difference of dates comes out in seconds)
    let whole = |v: &ScalarValue| match v.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(Some(n)) if matches!(v.data_type(), DataType::Date64) => Some(n / 86_400_000),
        ScalarValue::Int64(Some(n)) if v.data_type().is_integer() || v.data_type() == DataType::Date32 => Some(n),
        _ => None,
    };
    let (lo, hi) = (whole(lo)?, whole(hi)?);
    (hi >= lo).then(|| hi.abs_diff(lo).saturating_add(1)) // (a BIGINT column may hold its least and its greatest value)
}

/// How many different values a column holds, as the planner may take it: the smallest of its sketch's count and what its
/// range could hold (`span`), no more than the rows and at least one. None when neither is known.
pub fn distinct(sketched: Option<u64>, range: Option<(&ScalarValue, &ScalarValue)>, rows: u64) -> Option<usize> {
    let spanned = range.and_then(|(lo, hi)| span(lo, hi));
    [sketched, spanned].into_iter().flatten().min().map(|n| (n as usize).min(rows as usize).max(1))
}

/// How far a sketch's count may land from the true count, as a share of it: one standard error of HyperLogLog's
/// estimate over M registers (1.04/√M), about 6.5% at 256.
pub fn error() -> f64 {
    1.04 / (M as f64).sqrt()
}

/// The least and greatest value in `cols` (None if they can't be ordered).
pub fn min_max(cols: &[ArrayRef]) -> Option<(ScalarValue, ScalarValue)> {
    let (mut lo, mut hi) = (MinAccumulator::try_new(cols.first()?.data_type()).ok()?, MaxAccumulator::try_new(cols[0].data_type()).ok()?);
    cols.iter().try_for_each(|c| lo.update_batch(&[c.clone()]).and_then(|_| hi.update_batch(&[c.clone()]))).ok()?;
    Some((lo.evaluate().ok()?, hi.evaluate().ok()?))
}

/// What the planner knows of a change's rows, which no catalog entry tells of: how many they are, and about how many values each
/// column holds that can be a join key (`Looks`). One whose rows mostly hold a value of their own is told as one fewer than they
/// are: as many as its rows, the planner takes it for a table's key, and these rows needn't hold every value it has; untold, it
/// counts a value for each row of a join it went through, and 15,000 customers each joined to 800 suppliers looked like
/// 12 million. Inexact: nothing may answer a query from it.
pub fn statistics(schema: &SchemaRef, batches: &[RecordBatch]) -> Statistics {
    let looks = Looks::over(batches);
    let mut stats = Statistics { num_rows: Precision::Inexact(looks.rows), ..Statistics::new_unknown(schema) };
    for (f, column) in schema.fields().iter().zip(&mut stats.column_statistics).filter(|(f, _)| joins(f.data_type())) {
        if let Some(n) = looks.values(f.name()).filter(|_| looks.rows > 1) { // (one row is no key either, and has one value anywhere)
            column.distinct_count = Precision::Inexact(if n * 2 < looks.rows { n } else { looks.rows - 1 });
        }
    }
    stats
}

/// Some rows of `batches`, taken all over them, and the row after each: enough to tell about how many values a column holds
/// (within a third or so) whatever order its rows come in, at the same small cost for a hundred rows as for a million.
struct Looks<'a> {
    rows: usize,
    here: Vec<(&'a RecordBatch, UInt32Array)>, // (the rows looked at, by batch)
    next: Vec<(&'a RecordBatch, UInt32Array)>, // (the one after each, in the batch after where a batch ends: each insert's may hold a value of its own. The last row's is itself)
}

impl<'a> Looks<'a> {
    const MOST: usize = 2048;

    /// One look at each `rows / MOST` rows, at whichever of them (no period in the rows is met in step); at all, where they are few.
    fn over(batches: &'a [RecordBatch]) -> Self {
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let (n, all) = (rows.min(Self::MOST) as u64, rows as u64);
        let row = |i: u64| if n < all { (i * all + crate::hashes::mix(i + 1) % all) / n } else { i };
        let taken = |row: &dyn Fn(u64) -> u64| { // (in the rows' order)
            let (mut before, mut next) = (0, 0);
            batches.iter().filter_map(|b| {
                let after = before + b.num_rows() as u64;
                let mut at = vec![];
                while next < n && row(next) < after {
                    at.push((row(next) - before) as u32);
                    next += 1;
                }
                before = after;
                (!at.is_empty()).then(|| (b, UInt32Array::from(at)))
            }).collect()
        };
        Looks { rows, here: taken(&row), next: taken(&|i| (row(i) + 1).min(all - 1)) }
    }

    /// About how many values `column` holds: told by how those met grow from half of the looks to all. Of N values met by chance,
    /// n looks meet N(1 - e^(-n/N)), so with `half` met by half and `all` by all, N is half² / (2 half - all). No more than its rows
    /// change value from one to the next, which tells a sorted column. None for a column that isn't there, or is all NULL.
    fn values(&self, column: &str) -> Option<usize> {
        let hashes = |at: &[(&RecordBatch, UInt32Array)]| {
            let (mut all, mut some) = (vec![], vec![]);
            for (b, at) in at {
                let values = datafusion::arrow::compute::take(b.column_by_name(column)?, at, None).ok()?;
                crate::hashes::value_hashes(&values, &mut some).ok()?;
                all.extend_from_slice(&some);
            }
            Some(all)
        };
        let (here, next) = (hashes(&self.here)?, hashes(&self.next)?);
        let turns = here.iter().zip(&next).filter(|(here, next)| here != next).count() as u64;
        let met: Vec<u64> = here.iter().copied().filter(|h| *h != crate::hashes::NULL_HASH).collect();
        let distinct = |step: usize| {
            let mut h: Vec<u64> = met.iter().step_by(step).copied().collect();
            h.sort_unstable();
            h.dedup();
            h.len() as u64
        };
        let (half, all, rows) = (distinct(2), distinct(1), self.rows as u64);
        let most = (all * rows).checked_div(met.len() as u64)?;
        let most = most.min(rows * turns / here.len() as u64).max(all);
        Some((match 2 * half - all.min(2 * half) {
            0 => most, // (none came again)
            again => (half * half / again).clamp(all, most),
        }) as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::Field;
    use std::sync::Arc;

    /// A change's rows tell the columns that hold few values, from a small part of them: 25 nations or 5,000 stores, whatever order
    /// they come in and however many batches; one that holds a value a row is told just short of them, never as a key; and nothing
    /// is said of one that joins nothing, of one that isn't there, nor of one that holds only NULLs.
    #[test]
    fn a_changes_rows_tell_which_columns_hold_few_values() {
        let whole = |name: &str| Field::new(name, DataType::Int64, true);
        let schema: SchemaRef = Arc::new(Schema::new(vec![whole("id"), whole("held"), Field::new("price", DataType::Float64, true), whole("missing"), whole("null")]));
        let any = |i: i64| (crate::hashes::mix(i as u64 + 1) >> 1) as i64;
        for (rows, batches) in [(300_000i64, 1usize), (100_000, 7), (100_000, 30_000), (2_000, 3)] {
            for values in [1i64, 25, 300, 1_000, 5_000].into_iter().filter(|v| v * 8 <= rows) {
                let (by_chance, in_turn, sorted) = (|i: i64| any(i) % values, |i: i64| i % values, |i: i64| i * values / rows);
                for (order, held) in [("by chance", &by_chance as &dyn Fn(i64) -> i64), ("in turn", &in_turn), ("sorted", &sorted)] {
                    let batch = |from: i64, to: i64| {
                        let column = |of: &dyn Fn(i64) -> i64| Arc::new(Int64Array::from_iter_values((from..to).map(of))) as ArrayRef;
                        let price = Arc::new(Float64Array::from_iter_values((from..to).map(|i| i as f64))) as ArrayRef;
                        let null = Arc::new(Int64Array::from_iter((from..to).map(|_| None::<i64>))) as ArrayRef;
                        RecordBatch::try_from_iter_with_nullable([("held", column(held), true), ("id", column(&|i| i), true), ("price", price, true), ("null", null, true)]).unwrap()
                    };
                    let cut = |i: usize| rows * i as i64 / batches as i64;
                    let s = statistics(&schema, &(0..batches).map(|i| batch(cut(i), cut(i + 1))).collect::<Vec<_>>());
                    let (what, told) = (format!("{rows} rows in {batches} batches, {values} values {order}"), |i: usize| s.column_statistics[i].distinct_count.get_value().copied());
                    assert_eq!(s.num_rows, Precision::Inexact(rows as usize), "{what}");
                    assert_eq!([0, 2, 3, 4].map(told), [Some(rows as usize - 1), None, None, None], "{what}: a number of its own each, a price, no column, NULLs");
                    let n = told(1).unwrap_or_default() as i64;
                    assert!(values * 2 / 3 <= n && n <= values * 3 / 2, "{what}: told {n}");
                }
            }
        }
        assert_eq!(statistics(&schema, &[]).num_rows, Precision::Inexact(0));
        let one = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![7])) as ArrayRef)]).unwrap();
        assert_eq!(statistics(&one.schema(), &[one]).column_statistics[0].distinct_count, Precision::Absent, "a row alone: told as a value of a row, it would be a key");
    }

    fn sketched(values: Vec<Option<i64>>) -> String {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let mut s = Sketches::new(&schema);
        for chunk in values.chunks(1000) {
            s.add(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(chunk.to_vec()))]).unwrap());
        }
        s.done().remove("k").unwrap()
    }

    /// A null counts for nothing: a column's registers with nulls among its values are those of its values alone, and a
    /// column of a few thousand different values counts about that many.
    #[test]
    fn a_sketch_counts_a_columns_values_and_never_its_nulls() {
        let values: Vec<Option<i64>> = (0..5000).map(Some).collect();
        let with_nulls: Vec<Option<i64>> = (0..5000).flat_map(|v| [Some(v), None]).collect();
        assert_eq!(sketched(with_nulls), sketched(values.clone()));
        let n = crate::hll_registers::count(&registers(&sketched(values)).unwrap().1);
        assert!((4500..5500).contains(&n), "{n}");
        assert_eq!(crate::hll_registers::count(&registers(&sketched(vec![None; 3000])).unwrap().1), 0);
    }

    /// The registers of a sliced column with nulls (its bitmap at an offset) are those of asking each row `is_valid`, the
    /// way it was read before.
    #[test]
    fn a_sliced_columns_sketch_is_its_rows_asked_one_by_one() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let whole = Int64Array::from((0..10_000).map(|v| (v % 7 != 0).then_some(v * 31)).collect::<Vec<_>>());
        for (at, len) in [(3, 5000), (1001, 777), (0, 10_000), (9_999, 1)] {
            let c: ArrayRef = Arc::new(whole.slice(at, len));
            let mut s = Sketches::new(&schema);
            s.add(&RecordBatch::try_new(schema.clone(), vec![c.clone()]).unwrap());
            let mut hashes = vec![];
            crate::hashes::value_hashes(c.as_ref(), &mut hashes).unwrap();
            let mut regs = [0u8; M];
            for h in hashes.into_iter().enumerate().filter(|(row, _)| c.is_valid(*row)).map(|(_, h)| h) {
                crate::hll_registers::add(&mut regs, h);
            }
            assert_eq!(s.0[0].2, regs, "slice at {at}, {len} rows");
        }
    }

    /// The registers that are not zero, as (index, rank).
    fn nonzero(regs: &[u8]) -> Vec<(usize, u8)> {
        regs.iter().enumerate().filter(|(_, &r)| r > 0).map(|(i, &r)| (i, r)).collect()
    }

    /// The same registers on every build: the hash is `value_hashes`, which must not change for a type taken.
    #[test]
    fn a_sketch_is_the_same_on_every_build() {
        let of = |data_type: DataType, col: ArrayRef| {
            let schema = Arc::new(Schema::new(vec![Field::new("k", data_type, false)]));
            let mut s = Sketches::new(&schema);
            s.add(&RecordBatch::try_new(schema.clone(), vec![col]).unwrap());
            s
        };
        let ints = of(DataType::Int64, Arc::new(Int64Array::from(vec![1, 2, 3])));
        let strings = of(DataType::Utf8, Arc::new(StringArray::from(vec!["a", "pondra", "a string longer than twelve bytes"])));
        let pinned = (nonzero(&ints.0[0].2), nonzero(&strings.0[0].2));
        assert_eq!(pinned, (vec![(25, 3), (158, 6), (193, 1)], vec![(81, 3), (109, 3), (232, 2)]));
        let text = strings.done().remove("k").unwrap();
        let bytes = base64::engine::general_purpose::STANDARD.decode(&text).unwrap();
        assert_eq!((bytes.len(), bytes[0]), (M + 1, FORMAT));
    }

    /// A register past the largest either format makes is no sketch: an M-byte or M + 1-byte text holding a 200 estimates to
    /// None, so the planner never panics on it.
    #[test]
    fn a_register_past_the_rule_is_no_sketch() {
        let mut bad = vec![0u8; M];
        bad[0] = 200;
        let format_0 = base64::engine::general_purpose::STANDARD.encode(&bad);
        let format_1 = base64::engine::general_purpose::STANDARD.encode(std::iter::once(FORMAT).chain(bad.iter().copied()).collect::<Vec<u8>>());
        assert_eq!(estimate(&format_0), None);
        assert_eq!(estimate(&format_1), None);
    }

    /// `sketch::add` keeps the table's sketch when a file's is a text with a register past the rule.
    #[cfg(feature = "lake")]
    #[test]
    fn a_file_with_a_bad_register_leaves_the_tables_sketch() {
        let good = sketched((0..100).map(Some).collect());
        let mut bad = vec![0u8; M];
        bad[0] = 200;
        let bad = base64::engine::general_purpose::STANDARD.encode(&bad);
        let mut meta = TableMeta::default();
        meta.sketch.insert("k".into(), good.clone());
        let mut files = [DataFile { sketch: BTreeMap::from([("k".to_string(), bad)]), ..Default::default() }];
        add(&mut meta, &mut files);
        assert_eq!(meta.sketch["k"], good);
    }

    /// A column's sketch as one column's estimate.
    fn estimated(data_type: DataType, col: ArrayRef) -> u64 {
        let schema = Arc::new(Schema::new(vec![Field::new("k", data_type, true)]));
        let mut s = Sketches::new(&schema);
        s.add(&RecordBatch::try_new(schema.clone(), vec![col]).unwrap());
        estimate(&s.done()["k"]).unwrap()
    }

    /// Strings (half short, half long), dates and decimals each count about their distinct values. 256 registers are about
    /// 6.5% off (one deviation): over ten disjoint ranges of 5,000 the counts average within 5% of the truth and none is a
    /// quarter off (four deviations). The hash is the same on every build, so the counts are too.
    #[test]
    fn strings_dates_and_decimals_count_about_their_values() {
        let n = 5_000i64;
        let made: [(DataType, &dyn Fn(i64) -> ArrayRef); 3] = [
            (DataType::Utf8, &|at| Arc::new(StringArray::from((at..at + n).map(|v| if v % 2 == 0 { format!("s{v:07}") } else { format!("a much longer value number {v:06}") }).collect::<Vec<_>>()))),
            (DataType::Date32, &|at| Arc::new(Date32Array::from((at..at + n).map(|v| v as i32).collect::<Vec<_>>()))),
            (DataType::Decimal128(18, 2), &|at| Arc::new(Decimal128Array::from((at..at + n).map(i128::from).collect::<Vec<_>>()).with_precision_and_scale(18, 2).unwrap())),
        ];
        for (t, make) in made {
            let off: Vec<f64> = (0..10).map(|k| estimated(t.clone(), make(k * n)) as f64 / n as f64 - 1.0).collect();
            let mean = off.iter().sum::<f64>() / off.len() as f64;
            assert!(mean.abs() <= 0.05 && off.iter().all(|o| o.abs() <= 0.25), "{t}: {off:?}");
        }
    }

    /// The table-and-file merges the format rule: a merge is written in the older of its two formats.
    #[cfg(feature = "lake")]
    #[test]
    fn old_and_new_sketches_merge_in_the_older_format() {
        let old = "BAYCBwIDBAQCAwMDBgQEBgUDBwUCBQcCBQMEBgIHBQIGBAgIBgMCAwQEAwcDAwIFBAYIAwMCAwMGBAkHBQYDBwQJAwUKBQIFBAMDBAUFBgYFBAMFAwMCBAMGBAMGAgcCBgYHBAMEAwcDAwMIAwQGBAIJAgIFCgcFBgQEAwcFBQYJBAMDAwQCAgIFBAYHBAMFBQUGAwMEAggGBwMKAgMDBQUCAwMDAwUCBgMEAwYDBwQEBQMDBAYEAgEGCgQDBAUDAwUFBAYEBwIEBAIFAw0CAggFBQUDAwIGBAQCAwUGBAUEBQUFAwYHBgUGBAQDBQcFAwIFBAQEBAUFBgQDBAIIAQ==";
        let (_, old_regs) = registers(old).unwrap();
        let new1 = sketched((0..5000).map(|v| Some(v * 3 + 1)).collect());
        let new2 = sketched((0..5000).map(|v| Some(v * 7 + 2)).collect());
        let (_, new1_regs) = registers(&new1).unwrap();
        let (_, new2_regs) = registers(&new2).unwrap();
        let max = |a: &[u8], b: &[u8]| a.iter().zip(b).map(|(x, y)| *x.max(y)).collect::<Vec<u8>>();
        let merge = |table: Option<&str>, file: &str| {
            let mut meta = TableMeta::default();
            if let Some(t) = table {
                meta.sketch.insert("k".into(), t.into());
            }
            let mut files = [DataFile { sketch: BTreeMap::from([("k".to_string(), file.to_string())]), ..Default::default() }];
            add(&mut meta, &mut files);
            meta.sketch.get("k").cloned()
        };
        // format 0 + format 1: format 0 (M bytes) holding the max of both
        let (format, regs) = registers(&merge(Some(old), &new1).unwrap()).unwrap();
        assert_eq!((format, regs), (0, max(&old_regs, &new1_regs)));
        assert_eq!(base64::engine::general_purpose::STANDARD.decode(merge(Some(old), &new1).unwrap()).unwrap().len(), M);
        // format 1 + format 1: format 1 holding the max
        let (format, regs) = registers(&merge(Some(&new1), &new2).unwrap()).unwrap();
        assert_eq!((format, regs), (FORMAT, max(&new1_regs, &new2_regs)));
        // format 0 + format 0: format 0
        assert_eq!(merge(Some(old), old).unwrap(), old);
        // an empty table + a format-1 file: the file's text
        assert_eq!(merge(None, &new1).unwrap(), new1);
        // a file sketch of M + 1 bytes led by another byte is skipped, and the table's stays
        let other = base64::engine::general_purpose::STANDARD.encode(vec![2u8; M + 1]);
        assert_eq!(merge(Some(&new1), &other).unwrap(), new1);
        // a format-0 text estimates as its registers
        assert_eq!(estimate(old), Some(crate::hll_registers::count(&old_regs)));
    }
}
