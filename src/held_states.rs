//! An aggregate's states as they came: a group that has had one state so far holds it where it lies, in the batch it came
//! in, and only a second state makes the group read either. Most of a view's groups have one row in its table, so reading
//! the whole view passes their states on, through a partial and a final aggregation, without decoding or copying one.
//!
//! The states are BINARY of any size (a sketch's bytes). They come and go as BinaryView, whose rows share a batch's
//! buffers; BINARY becomes one without a copy.

use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayBuilder, ArrayRef, AsArray, BinaryViewArray, BinaryViewBuilder, UInt32Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, interleave, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::EmitTo;

use crate::hll::for_counted;

/// A group's states, merged.
pub(crate) trait Merged {
    /// Whether it holds nothing yet.
    fn is_empty(&self) -> bool;
    /// Merges a state, refused if its bytes are none; gives the change in heap bytes.
    fn merge_state(&mut self, state: &[u8]) -> Result<isize>;
    /// Refuses bytes that are no state, as `merge_state` does.
    fn check_state(state: &[u8]) -> Result<()>;
    /// Appends its state to `out`.
    fn write_state(&mut self, out: &mut Vec<u8>);
}

/// Which state a group holds: its batch, counted from the first one ever kept, and the row in it.
type At = Option<(u32, u32)>;

/// The states that the groups of one aggregate hold.
#[derive(Debug, Default)]
pub(crate) struct Held {
    /// Each group's held state. None: the group has had no state, or its states are merged.
    at: Vec<At>,
    /// The batches that groups hold states in.
    batches: VecDeque<Batch>,
    /// How many batches were let go from the front: `batches[0]` is the batch numbered `gone`.
    gone: u32,
    /// The bytes of the batches' states.
    bytes: usize,
}

/// A batch's states, and how many groups hold one of them: with none left it is let go.
#[derive(Debug)]
struct Batch {
    states: BinaryViewArray,
    groups: usize,
    bytes: usize,
}

impl Held {
    /// Gives each `valid` row's state to its group in `groups`, by `to`: held when the group has none, else merged, after
    /// the one it held. `raw` states (not an aggregate's own) are checked as they are held. Gives the change in the heap
    /// bytes of `groups`.
    pub(crate) fn add<M: Merged>(&mut self, groups: &mut [M], states: &dyn Array, to: &[usize], valid: Option<&NullBuffer>, raw: bool) -> Result<isize> {
        let views = cast(states, &DataType::BinaryView)?;
        let states = views.as_binary_view();
        if self.at.len() < groups.len() {
            self.at.resize(groups.len(), None);
        }
        let this = self.gone + self.batches.len() as u32;
        let mut holding = Vec::new();
        let mut delta = 0;
        for_counted!(states.len(), valid, row => {
            let (g, state) = (to[row], states.value(row));
            if self.at[g].is_none() && groups[g].is_empty() {
                if raw {
                    M::check_state(state)?;
                }
                self.at[g] = Some((this, row as u32));
                holding.push((g, row as u32));
            } else {
                if let Some((batch, first)) = self.at[g].take() {
                    let from = if batch == this { states } else { &self.batch(batch).states };
                    delta += groups[g].merge_state(from.value(first as usize))?;
                    if batch != this {
                        self.leave(batch);
                    }
                }
                delta += groups[g].merge_state(state)?;
            }
        });
        holding.retain(|&(g, row)| self.at[g] == Some((this, row)));
        self.keep(states, holding)?;
        Ok(delta)
    }

    /// Keeps a batch for the groups `holding` one of its states: whole, or only their rows when those are few (so a group's
    /// one state doesn't keep a big batch).
    fn keep(&mut self, states: &BinaryViewArray, holding: Vec<(usize, u32)>) -> Result<()> {
        if holding.is_empty() {
            return Ok(());
        }
        let mut states = states.clone();
        if holding.len() < states.len() / 2 {
            let rows: UInt32Array = holding.iter().map(|(_, row)| *row).collect();
            states = take(&states, &rows, None)?.as_binary_view().gc();
            for (row, (g, _)) in holding.iter().enumerate() {
                self.at[*g] = self.at[*g].map(|(batch, _)| (batch, row as u32));
            }
        }
        let bytes = states.total_buffer_bytes_used() + size_of_val(&states.views()[..]);
        self.bytes += bytes;
        self.batches.push_back(Batch { states, groups: holding.len(), bytes });
        Ok(())
    }

    /// Merges every state held, for groups that get something else than states next. Gives the change in the heap bytes of
    /// `groups`.
    pub(crate) fn settle<M: Merged>(&mut self, groups: &mut [M]) -> Result<isize> {
        let mut delta = 0;
        for (g, at) in std::mem::take(&mut self.at).into_iter().enumerate() {
            if let Some((batch, row)) = at {
                delta += groups[g].merge_state(self.batch(batch).states.value(row as usize))?;
                self.leave(batch);
            }
        }
        Ok(delta)
    }

    fn batch(&self, batch: u32) -> &Batch {
        &self.batches[(batch - self.gone) as usize]
    }

    /// One group holds a state of `batch` no more.
    fn leave(&mut self, batch: u32) {
        let b = &mut self.batches[(batch - self.gone) as usize];
        b.groups -= 1;
        if b.groups == 0 {
            self.bytes -= b.bytes;
            *b = Batch { states: BinaryViewBuilder::new().finish(), groups: 0, bytes: 0 };
            while self.batches.front().is_some_and(|b| b.groups == 0) {
                self.batches.pop_front();
                self.gone += 1;
            }
        }
    }

    /// The state that group `g` holds.
    pub(crate) fn state(&self, g: usize) -> Option<&[u8]> {
        let (batch, row) = (*self.at.get(g)?)?;
        Some(self.batch(batch).states.value(row as usize))
    }

    /// The states of the first groups, `groups` being what each has merged.
    pub(crate) fn states<M: Merged>(&self, groups: &mut [M]) -> Result<ArrayRef> {
        let mut written = BinaryViewBuilder::new();
        let mut bytes = Vec::new();
        let rows: Vec<(usize, usize)> = groups
            .iter_mut()
            .enumerate()
            .map(|(g, merged)| match self.at.get(g) {
                Some(Some((batch, row))) => ((batch - self.gone) as usize + 1, *row as usize),
                _ => {
                    bytes.clear();
                    merged.write_state(&mut bytes);
                    written.append_value(&bytes);
                    (0, written.len() - 1)
                }
            })
            .collect();
        let written = written.finish();
        if written.len() == rows.len() {
            return Ok(Arc::new(written));
        }
        let from: Vec<&dyn Array> = std::iter::once(&written as &dyn Array).chain(self.batches.iter().map(|b| &b.states as &dyn Array)).collect();
        Ok(interleave(&from, &rows)?)
    }

    /// Lets go of the states of the groups that `emit_to` takes.
    pub(crate) fn let_go(&mut self, emit_to: EmitTo) {
        let some = match emit_to {
            EmitTo::First(n) if n < self.at.len() => EmitTo::First(n),
            _ => EmitTo::All,
        };
        for (batch, _) in some.take_needed(&mut self.at).into_iter().flatten() {
            self.leave(batch);
        }
    }

    pub(crate) fn size(&self) -> usize {
        self.at.capacity() * size_of::<At>() + self.batches.capacity() * size_of::<Batch>() + self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::BinaryArray;
    use datafusion::common::exec_err;

    /// Numbers added up; a state is the sum in decimal, padded so that it lies in a buffer. "" is refused.
    #[derive(Debug, Default)]
    struct Sum(Option<u64>);

    impl Merged for Sum {
        fn is_empty(&self) -> bool {
            self.0.is_none()
        }

        fn merge_state(&mut self, state: &[u8]) -> Result<isize> {
            Self::check_state(state)?;
            let n: u64 = std::str::from_utf8(state).unwrap().parse().unwrap();
            let was = self.0.replace(self.0.unwrap_or(0) + n);
            Ok(if was.is_none() { 1 } else { 0 })
        }

        fn check_state(state: &[u8]) -> Result<()> {
            if state.is_empty() {
                return exec_err!("no state");
            }
            Ok(())
        }

        fn write_state(&mut self, out: &mut Vec<u8>) {
            out.extend(text(self.0.unwrap_or(0)).into_bytes());
        }
    }

    fn text(n: u64) -> String {
        format!("{n:0>20}")
    }

    fn states(ns: &[u64]) -> BinaryArray {
        ns.iter().map(|n| Some(text(*n).into_bytes())).collect()
    }

    /// What `held` and `groups` hold, taken by `emit_to`, as numbers.
    fn taken(held: &mut Held, groups: &mut Vec<Sum>, emit_to: EmitTo) -> Vec<u64> {
        let mut out = emit_to.take_needed(groups);
        let states = held.states(&mut out).unwrap();
        held.let_go(emit_to);
        states.as_binary_view().iter().map(|s| std::str::from_utf8(s.unwrap()).unwrap().parse().unwrap()).collect()
    }

    /// Any batches and any way out give each group's sum: a second state in the same batch or a later one, some groups
    /// taken first, and nothing kept after.
    #[test]
    fn a_groups_states_add_up() {
        for first in [0, 1, 3, 7] {
            let (mut held, mut groups) = (Held::default(), Vec::new());
            let mut want = vec![0; 8];
            for (batch, to) in [vec![0, 1, 2, 3], vec![4, 4, 0, 5], vec![6, 1, 1, 1], vec![7, 7, 7, 7], vec![5, 0, 1, 2]].iter().enumerate() {
                let ns: Vec<u64> = (0..4).map(|i| 10 * batch as u64 + i + 1).collect();
                for (g, n) in to.iter().zip(&ns) {
                    want[*g] += n;
                }
                groups.resize_with(groups.len().max(to.iter().max().unwrap() + 1), Sum::default);
                held.add(&mut groups, &states(&ns), to, None, true).unwrap();
            }
            let mut got = taken(&mut held, &mut groups, EmitTo::First(first));
            got.extend(taken(&mut held, &mut groups, EmitTo::All));
            assert_eq!(got, want, "the first {first}, then the others");
            assert_eq!((held.bytes, held.batches.len()), (0, 0));
        }
    }

    /// A group with one state is never read, and keeps the batch it came in; a few such groups keep a copy of their rows.
    #[test]
    fn one_state_stays_where_it_lies() {
        let (mut held, mut groups) = (Held::default(), vec![]);
        groups.resize_with(1000, Sum::default);
        let batch = states(&(0..1000).collect::<Vec<_>>());
        held.add(&mut groups, &batch, &(0..1000).collect::<Vec<_>>(), None, false).unwrap();
        assert!(groups.iter().all(Merged::is_empty));
        assert_eq!(held.state(7).unwrap().as_ptr(), batch.value(7).as_ptr());
        let out = held.states(&mut groups).unwrap();
        assert_eq!(out.as_binary_view().value(999).as_ptr(), batch.value(999).as_ptr());

        let (mut held, mut groups) = (Held::default(), vec![]);
        groups.resize_with(3, Sum::default);
        held.add(&mut groups, &batch, &(0..1000).map(|i| i.min(2)).collect::<Vec<_>>(), None, false).unwrap();
        assert_eq!(held.batches[0].states.len(), 2);
        assert_eq!(held.state(1).unwrap(), text(1).as_bytes());
        assert!(held.size() < 1000, "{}", held.size());
        assert_eq!(taken(&mut held, &mut groups, EmitTo::All), [0, 1, (2..1000).sum()]);
    }

    /// NULL rows are skipped, a column's bad state is refused where it is held, and `settle` merges what is held.
    #[test]
    fn nulls_bad_states_and_settling() {
        let (mut held, mut groups) = (Held::default(), vec![Sum::default(), Sum::default()]);
        let some = NullBuffer::from(vec![true, false, false]);
        assert_eq!(held.add(&mut groups, &states(&[5, 6, 7]), &[0, 0, 1], Some(&some), true).unwrap(), 0);
        assert_eq!(held.settle(&mut groups).unwrap(), 1);
        assert_eq!((groups[0].0, held.bytes), (Some(5), 0));
        assert_eq!(taken(&mut held, &mut groups, EmitTo::All), [5, 0]);
        let bad = BinaryArray::from(vec![b"".as_slice()]);
        assert!(held.add(&mut [Sum::default()], &bad, &[0], None, true).is_err());
    }
}
