//! The order of a `cluster_by` table's rows in its files (`Ordered`). Over one column, by it. Over two or more, Hilbert order (ADR-021). Rows sorted by (a, b) are
//! grouped by a alone: every stretch of them spans all of b, so a filter on b skips nothing.
//! Ordered along a Hilbert curve through the columns' ranks, rows next to each other are near in
//! every column at once, so each row group holds a narrow range of each, and a filter on any one
//! skips most of them (what Databricks' liquid clustering does).
use anyhow::{anyhow, Result};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::kernels::rank::rank;
use datafusion::arrow::compute::{cast, concat, interleave_record_batch, lexsort_to_indices, sort_to_indices, SortColumn, SortOptions};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;

/// Rows held in memory, and the order a table's files keep them in: by its one cluster column and then its key, nulls last; along a
/// Hilbert curve through two or more (`curve`). Read a piece at a time, so what is held is the rows and one piece's copy.
pub struct Ordered {
    batches: Vec<RecordBatch>,
    starts: Vec<usize>, // (the place of each batch's first row among them all)
    order: Vec<u32>,
}

impl Ordered {
    pub fn of(batches: Vec<RecordBatch>, cluster: &[String], key: &[String]) -> Result<Ordered> {
        let order = match cluster {
            [_] if !batches.is_empty() => by_values(&batches, cluster.iter().chain(key))?,
            [_, _, ..] if !batches.is_empty() => curve(&batches, cluster)?,
            _ => (0..batches.iter().map(|b| b.num_rows() as u32).sum()).collect(),
        };
        let starts = batches.iter().scan(0, |next, b| Some(std::mem::replace(next, *next + b.num_rows()))).collect();
        Ok(Ordered { batches, starts, order })
    }

    /// How many rows there are.
    pub fn rows(&self) -> usize { self.order.len() }

    /// The rows from the `from`th on, `most` at most, as one batch.
    pub fn piece(&self, from: usize, most: usize) -> Result<RecordBatch> {
        let upto = from.saturating_add(most).min(self.rows());
        let at = |&i: &u32| {
            let b = self.starts.partition_point(|&s| s <= i as usize) - 1; // (the last to start there: one of no rows starts where the next does)
            (b, i as usize - self.starts[b])
        };
        let order: Vec<(usize, usize)> = self.order[from..upto].iter().map(at).collect();
        Ok(interleave_record_batch(&self.batches.iter().collect::<Vec<_>>(), &order)?)
    }
}

/// `batches`, held in memory, in the order a table's files keep (`Ordered`); as they come with no cluster column.
pub fn ordered(batches: Vec<RecordBatch>, cluster: &[String], key: &[String]) -> Result<Vec<RecordBatch>> {
    if cluster.is_empty() || batches.is_empty() {
        return Ok(batches);
    }
    Ok(vec![Ordered::of(batches, cluster, key)?.piece(0, usize::MAX)?])
}

/// The rows of `batches` by the values of `cols`, nulls last.
fn by_values<'a>(batches: &[RecordBatch], cols: impl Iterator<Item = &'a String>) -> Result<Vec<u32>> {
    let nulls_last = Some(SortOptions { descending: false, nulls_first: false });
    let by = cols.map(|c| {
        let values = whole(batches, c)?;
        // (a type arrow can't order goes as text: asked of no rows, as the sort itself tells)
        let values = match sort_to_indices(&values.slice(0, 0), None, None) {
            Ok(_) => values,
            Err(_) => cast(&values, &DataType::Utf8)?,
        };
        Ok(SortColumn { values, options: nulls_last })
    }).collect::<Result<Vec<_>>>()?;
    Ok(lexsort_to_indices(&by, None)?.values().to_vec())
}

/// The rows of `batches` along a Hilbert curve through columns `cols` (each by its rank among these rows).
fn curve(batches: &[RecordBatch], cols: &[String]) -> Result<Vec<u32>> {
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let (dims, bits) = (cols.len().min(8), (63 / cols.len().min(8)).min(31) as u32);
    let coords = cols[..dims].iter().map(|c| {
        let a = whole(batches, c)?;
        let ranks = match rank(&a, None) {
            Ok(r) => r,
            Err(_) => rank(&cast(&a, &DataType::Utf8)?, None)?, // (types rank can't order directly, as text)
        };
        let top = ranks.iter().max().copied().unwrap_or(0).max(1) as u64;
        Ok(ranks.into_iter().map(|r| (r as u64 * ((1 << bits) - 1) / top) as u32).collect::<Vec<u32>>())
    }).collect::<Result<Vec<_>>>()?;
    let mut keys: Vec<(u64, u32)> = (0..rows).map(|i| {
        let mut x = [0u32; 8];
        coords.iter().enumerate().for_each(|(d, c)| x[d] = c[i]);
        (index(&mut x[..dims], bits), i as u32)
    }).collect();
    keys.sort_unstable();
    Ok(keys.into_iter().map(|(_, i)| i).collect())
}

/// Column `c` of all of `batches`, in one piece.
fn whole(batches: &[RecordBatch], c: &str) -> Result<ArrayRef> {
    let parts = batches.iter().map(|b| b.column_by_name(c).map(|a| a.as_ref())).collect::<Option<Vec<_>>>().ok_or_else(|| anyhow!("no column {c}"))?;
    Ok(concat(&parts)?)
}

/// The distance along a Hilbert curve of point `x` (`bits` a coordinate): Skilling's "axes to
/// transpose" (2004), then its bits interleaved, most significant first.
fn index(x: &mut [u32], bits: u32) -> u64 {
    let n = x.len();
    let mut q = 1u32 << (bits - 1);
    while q > 1 {
        let p = q - 1;
        for i in 0..n {
            if x[i] & q != 0 {
                x[0] ^= p;
            } else {
                let t = (x[0] ^ x[i]) & p;
                x[0] ^= t;
                x[i] ^= t;
            }
        }
        q >>= 1;
    }
    for i in 1..n {
        x[i] ^= x[i - 1];
    }
    let (mut t, mut q) = (0, 1u32 << (bits - 1));
    while q > 1 {
        if x[n - 1] & q != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    x.iter_mut().for_each(|v| *v ^= t);
    (0..bits).rev().fold(0u64, |h, b| x.iter().fold(h, |h, v| (h << 1) | ((v >> b) & 1) as u64))
}

#[cfg(test)]
mod tests {
    /// The 2-D curve of order 1 visits (0,0), (0,1), (1,1), (1,0): each step moves one cell.
    #[test]
    fn walks_neighbours() {
        let order: Vec<u64> = [[0, 0], [0, 1], [1, 1], [1, 0]].iter().map(|p| super::index(&mut p.clone(), 1)).collect();
        assert_eq!(order, vec![0, 1, 2, 3]);
    }
}
