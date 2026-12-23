//! A sort whose code is in the program once. The standard library's `sort_by` is written out again for every place that
//! sorts, about 7 KB each: a hundred of them were 1.4 MB of the program, and part of the browser page's module. `order_by`
//! sorts the rows' places, once for all of them, and then moves each row once.
//!
//! `sort_by` stays where a query's own rows are sorted, and for plain numbers: there the list of places costs time.

use std::cmp::Ordering;

pub trait Sorts<T> {
    /// `sort_by`: rows that compare equal keep their order.
    fn order_by(&mut self, by: impl FnMut(&T, &T) -> Ordering);

    /// `sort_by_key`: rows whose keys are equal keep their order.
    fn order_by_key<K: Ord>(&mut self, mut key: impl FnMut(&T) -> K) { self.order_by(|a, b| key(a).cmp(&key(b))); }
}

impl<T> Sorts<T> for [T] {
    fn order_by(&mut self, mut by: impl FnMut(&T, &T) -> Ordering) {
        let mut from = places(self.len(), &mut |a, b| by(&self[a], &self[b]));
        // (each round of rows that take one another's places, moved by swaps)
        for first in 0..from.len() {
            let mut at = first;
            while from[at] != first {
                let next = std::mem::replace(&mut from[at], at);
                self.swap(at, next);
                at = next;
            }
            from[at] = at;
        }
    }
}

/// The places of `n` rows in the order `by` gives them.
fn places(n: usize, by: &mut dyn FnMut(usize, usize) -> Ordering) -> Vec<usize> {
    let mut places: Vec<usize> = (0..n).collect();
    places.sort_by(|a, b| by(*a, *b));
    places
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_ordered_as_the_standard_sort_orders_them() {
        // (seven keys over up to 200 rows: many are equal, and each row says where it stood)
        for n in [0usize, 1, 2, 3, 20, 21, 200] {
            let rows: Vec<(usize, String)> = (0..n).map(|i| (i * i % 7, format!("row {i}"))).collect();
            let (mut a, mut b, mut c) = (rows.clone(), rows.clone(), rows);
            a.sort_by(|x, y| y.0.cmp(&x.0));
            b.order_by(|x, y| y.0.cmp(&x.0));
            c.order_by_key(|x| std::cmp::Reverse(x.0));
            assert_eq!((&a, &a), (&b, &c), "{n} rows");
        }
    }
}
