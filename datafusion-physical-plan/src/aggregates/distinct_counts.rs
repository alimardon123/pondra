// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! `count(DISTINCT x)` of many groups, their values in one table.
//!
//! The aggregate itself has such a table for whole numbers alone. Any other type had an accumulator for each group: a hash
//! table with room for 512 texts before the first came (25 KB a group), and each batch taken apart group by group for them.
//! 20,000 groups of ten texts took twenty times the work of as many whole numbers, and 100,000 groups gigabytes.
//!
//! Here a value is found by its group's number and itself, as a GROUP BY of the two finds its groups. A new one counts.

use std::mem::size_of_val;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, UInt32Array,
    new_empty_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{cast, take};
use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use datafusion_common::{Result, exec_datafusion_err};
use datafusion_expr::{EmitTo, GroupsAccumulator};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;

use crate::aggregates::group_values::{GroupValues, new_group_values};
use crate::aggregates::order::GroupOrdering;

/// The accumulator of `aggregate`'s groups where that is a `count(DISTINCT x)` which has none of its own.
pub(super) fn distinct_counts(
    aggregate: &AggregateFunctionExpr,
) -> Result<Option<Box<dyn GroupsAccumulator>>> {
    let count = aggregate.fun().name() == "count" && aggregate.expressions().len() == 1;
    if !count || !aggregate.is_distinct() {
        return Ok(None);
    }
    // (its state is a list of the values, whoever makes it: a step with this accumulator reads what one without it wrote)
    let state = aggregate.state_fields()?;
    let [state] = &state[..] else { return Ok(None) };
    let DataType::List(value) = state.data_type() else {
        return Ok(None);
    };
    Ok(match held(value.data_type()) {
        true => Some(Box::new(DistinctCounts::try_new(Arc::clone(value))?)),
        false => None,
    })
}

/// Whether values of `t` are found by their bytes, as the accumulator of one group finds them.
fn held(t: &DataType) -> bool {
    t.is_floating()
        || t.is_temporal() && !matches!(t, DataType::Interval(_))
        || matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..))
        || matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        || matches!(
            t,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
        || matches!(t, DataType::FixedSizeBinary(_))
}

struct DistinctCounts {
    /// What a list of the state holds
    value: Arc<Field>,
    /// What `met` holds a value as
    kept: DataType,
    /// Each value once for its group: the group's number, then the value
    met: Box<dyn GroupValues>,
    /// All that `met` held, once some of the groups were given out, until more values come
    laid: Option<Laid>,
    /// How many each group has
    counts: Vec<i64>,
    /// Which of `met` each row of the last batch is
    ids: Vec<usize>,
}

/// Values that lie group by group, those of the groups not given out yet.
struct Laid {
    values: ArrayRef,
    /// Where in `values` each lies, the first group's first
    rows: UInt32Array,
}

impl DistinctCounts {
    fn try_new(value: Arc<Field>) -> Result<Self> {
        // (views: the texts of all groups may be more than one array of them holds, 2 GB)
        let kept = match value.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
            DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
            other => other.clone(),
        };
        let columns = vec![
            Field::new("group", DataType::UInt32, false),
            Field::new("value", kept.clone(), false),
        ];
        let met = new_group_values(Arc::new(Schema::new(columns)), &GroupOrdering::None)?;
        Ok(Self {
            value,
            kept,
            met,
            laid: None,
            counts: vec![],
            ids: vec![],
        })
    }

    /// Takes in values, none of them NULL, and the group of each.
    fn add(&mut self, values: ArrayRef, groups: UInt32Array) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        if let Some(laid) = self.laid.take() {
            let of = self.counts.iter().enumerate();
            let of = of.flat_map(|(g, &n)| std::iter::repeat_n(g as u32, n as usize));
            let of = UInt32Array::from_iter_values(of);
            self.counts.fill(0); // (counted again as they come in)
            self.add(take(&laid.values, &laid.rows, None)?, of)?;
        }
        let before = self.met.len();
        let of = groups.values().clone();
        self.met
            .intern(&[Arc::new(groups), values], &mut self.ids)?;
        // (a batch's new values are not numbered in the order of its rows)
        let mut new = vec![true; self.met.len() - before];
        for (&id, &group) in self.ids.iter().zip(of.iter()) {
            if id >= before && std::mem::take(&mut new[id - before]) {
                self.counts[group as usize] += 1;
            }
        }
        Ok(())
    }

    fn grown(&mut self, groups: usize) -> Result<()> {
        if groups > u32::MAX as usize {
            return Err(exec_datafusion_err!(
                "count(DISTINCT) of {groups} groups at once is more than it holds"
            ));
        }
        self.counts.resize(groups, 0);
        Ok(())
    }

    /// The rows of `values` that have one and that `filter` keeps, and the group of each.
    fn rows(
        &self,
        values: &ArrayRef,
        groups: impl Fn(usize) -> usize,
        filter: Option<&BooleanArray>,
    ) -> Result<(ArrayRef, UInt32Array)> {
        // (a dictionary's keys tell its values apart in one batch only)
        let values = match values.data_type() == &self.kept {
            true => Arc::clone(values),
            false => cast(values, &self.kept)?,
        };
        let nulls = values.logical_nulls().filter(|n| n.null_count() > 0);
        if nulls.is_none() && filter.is_none() {
            let groups = (0..values.len()).map(|row| groups(row) as u32);
            return Ok((values, UInt32Array::from_iter_values(groups)));
        }
        let kept = |row: &usize| {
            nulls.as_ref().is_none_or(|n| n.is_valid(*row))
                && filter.is_none_or(|f| f.is_valid(*row) && f.value(*row))
        };
        let rows = (0..values.len()).filter(kept).map(|row| row as u32);
        let rows = UInt32Array::from_iter_values(rows);
        let groups = rows.values().iter().map(|&row| groups(row as usize) as u32);
        let groups = UInt32Array::from_iter_values(groups);
        Ok((take(&values, &rows, None)?, groups))
    }

    /// The counts of the groups given out, and with `values` those too, the groups' one after another. The groups that stay
    /// are numbered from 0 again.
    ///
    /// Rows that come in their groups' order have their groups given out a batch at a time, thousands of times over: what stays
    /// is laid out once, and looked up again only when more rows come.
    fn out(
        &mut self,
        emit: EmitTo,
        values: bool,
    ) -> Result<(Vec<i64>, Option<ArrayRef>)> {
        let all = match emit {
            EmitTo::All => true,
            EmitTo::First(groups) => groups >= self.counts.len(),
        };
        let laid = match self.laid.take() {
            Some(laid) => Some(laid),
            None if all && !values => None,
            None => Some(self.laid_out()?),
        };
        if all {
            self.met.clear_shrink(0);
        }
        let counts = emit.take_needed(&mut self.counts);
        let Some(Laid { values: met, rows }) = laid else {
            return Ok((counts, None));
        };
        let given = counts.iter().sum::<i64>() as usize;
        let mut out = None;
        if values {
            let values = take(&met, &rows.slice(0, given), None)?;
            // (a part of the views holds the texts of all)
            out = Some(match values.data_type() {
                DataType::Utf8View if given < met.len() => {
                    Arc::new(values.as_string_view().gc()) as ArrayRef
                }
                DataType::BinaryView if given < met.len() => {
                    Arc::new(values.as_binary_view().gc())
                }
                _ => values,
            });
        }
        self.laid = (!all).then(|| Laid {
            values: met,
            rows: rows.slice(given, rows.len() - given),
        });
        Ok((counts, out))
    }

    /// The values `met` held, which holds none then.
    fn laid_out(&mut self) -> Result<Laid> {
        if self.met.is_empty() {
            let (values, rows) = (
                new_empty_array(&self.kept),
                UInt32Array::from_iter_values([]),
            );
            return Ok(Laid { values, rows });
        }
        let met = self.met.emit(EmitTo::All)?;
        self.met.clear_shrink(0); // (a table given out still finds what it held)
        // (where the next value of each group goes)
        let mut next = Vec::with_capacity(self.counts.len());
        let mut all = 0;
        for &count in &self.counts {
            next.push(all);
            all += count as usize;
        }
        let mut rows = vec![0_u32; all];
        let groups = met[0].as_primitive::<UInt32Type>().values();
        for (row, &group) in groups.iter().enumerate() {
            let next = &mut next[group as usize];
            rows[*next] = row as u32;
            *next += 1;
        }
        let (values, rows) = (Arc::clone(&met[1]), UInt32Array::from(rows));
        Ok(Laid { values, rows })
    }

    /// A list a group (or a row): `counts` tells how many of `values` each has.
    fn lists(
        &self,
        counts: impl Iterator<Item = usize>,
        values: ArrayRef,
    ) -> Result<Vec<ArrayRef>> {
        i32::try_from(values.len()).map_err(|_| {
            exec_datafusion_err!(
                "count(DISTINCT): {} values are more than one batch of its state holds",
                values.len()
            )
        })?;
        let values = match values.data_type() == self.value.data_type() {
            true => values,
            false => cast(&values, self.value.data_type())?,
        };
        let ends = OffsetBuffer::from_lengths(counts);
        let lists = ListArray::try_new(Arc::clone(&self.value), ends, values, None)?;
        Ok(vec![Arc::new(lists)])
    }
}

impl GroupsAccumulator for DistinctCounts {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        self.grown(total)?;
        let (values, groups) = self.rows(&values[0], |row| groups[row], filter)?;
        self.add(values, groups)
    }

    fn merge_batch(
        &mut self,
        state: &[ArrayRef],
        groups: &[usize],
        total: usize,
    ) -> Result<()> {
        self.grown(total)?;
        let lists = state[0].as_list::<i32>();
        let mut of = Vec::with_capacity(lists.values().len());
        for (list, &group) in lists.offsets().lengths().zip(groups) {
            of.resize(of.len() + list, group);
        }
        let values = lists
            .values()
            .slice(lists.value_offsets()[0] as usize, of.len());
        let (values, groups) = self.rows(&values, |value| of[value], None)?;
        self.add(values, groups)
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(self.out(emit, false)?.0)))
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let (counts, values) = self.out(emit, true)?;
        let values = values.unwrap_or_else(|| new_empty_array(&self.kept));
        self.lists(counts.iter().map(|&count| count as usize), values)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let (kept, rows) = self.rows(&values[0], |row| row, filter)?;
        let mut counts = vec![0; values[0].len()];
        rows.values()
            .iter()
            .for_each(|&row| counts[row as usize] = 1);
        self.lists(counts.into_iter(), kept)
    }

    fn size(&self) -> usize {
        let laid = self.laid.as_ref().map_or(0, |laid| {
            laid.values.get_array_memory_size() + laid.rows.get_array_memory_size()
        });
        size_of_val(self)
            + laid
            + self.met.size()
            + self.counts.capacity() * size_of::<i64>()
            + self.ids.capacity() * size_of::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use arrow::array::{Date32Array, DictionaryArray, Float64Array, StringViewArray};
    use arrow::datatypes::Int32Type;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::col;

    use super::*;

    /// `count(DISTINCT x)` of an `x` such as `values`.
    fn accumulator(values: &ArrayRef) -> Result<Box<dyn GroupsAccumulator>> {
        let made = accumulator_of(values.data_type())?;
        Ok(made.expect("one table for its groups"))
    }

    /// Two steps, groups given out before all have come (as from rows in their order), a FILTER, NULLs and repeats: each group
    /// has as many values as a set of its own holds.
    #[test]
    fn each_groups_values_are_counted_once() -> Result<()> {
        let text = |n: usize| format!("a name of more than twelve letters {n}");
        type Make = Box<dyn Fn(&[Option<usize>]) -> ArrayRef>;
        let kinds: [Make; 4] = [
            Box::new(move |v| {
                let texts = v.iter().map(|n| n.map(text));
                Arc::new(texts.collect::<StringViewArray>())
            }),
            Box::new(|v| {
                let days = v.iter().map(|n| n.map(|n| n as i32));
                Arc::new(days.collect::<Date32Array>())
            }),
            Box::new(|v| {
                let halves = v.iter().map(|n| n.map(|n| n as f64 / 2.0));
                Arc::new(halves.collect::<Float64Array>())
            }),
            Box::new(|v| {
                let short = v.iter().map(|n| n.map(|n| format!("{n}")));
                let short = short.collect::<Vec<_>>();
                let short = short.iter().map(|n| n.as_deref());
                Arc::new(short.collect::<DictionaryArray<Int32Type>>())
            }),
        ];
        for make in kinds {
            let mut seed = 7_u64;
            let mut some = |below: usize| {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (seed >> 33) as usize % below
            };
            let empty = make(&[]);
            let (mut sets, mut done) = (vec![], 0);
            let (mut last, mut counts) = (accumulator(&empty)?, vec![]);
            let mut first = accumulator(&empty)?;
            for batch in 0..40 {
                // (groups `done` to `done + 30`, as this step numbers them)
                let rows = 1 + some(300);
                let groups = (0..rows).map(|_| some(30)).collect::<Vec<_>>();
                let values = (0..rows).map(|_| Some(some(40)).filter(|n| *n > 0));
                let values = values.collect::<Vec<_>>();
                let keep = (0..rows).map(|_| Some(some(9)).filter(|n| *n > 0));
                let keep = keep.map(|n| n.map(|n| n > 2)).collect::<BooleanArray>();
                let filter = Some(&keep).filter(|_| batch % 2 == 0);
                let array = make(&values);
                sets.resize(done + 30, HashSet::new());
                for row in 0..rows {
                    let kept = filter.is_none_or(|f| f.is_valid(row) && f.value(row));
                    if let Some(value) = values[row].filter(|_| kept) {
                        sets[done + groups[row]].insert(value);
                    }
                }
                let state = match batch % 5 {
                    4 => {
                        // (rows sent on as they came)
                        let state = first.convert_to_state(&[array], filter)?;
                        let of = groups.iter().map(|g| done + g).collect::<Vec<_>>();
                        last.merge_batch(&state, &of, done + 30)?;
                        continue;
                    }
                    3 => {
                        first.update_batch(&[array], &groups, filter, 30)?;
                        first.state(EmitTo::First(some(30) + 1))?
                    }
                    _ => {
                        first.update_batch(&[array], &groups, filter, 30)?;
                        continue;
                    }
                };
                let of = (done..done + state[0].len()).collect::<Vec<_>>();
                last.merge_batch(&state, &of, done + 30)?;
                done += of.len();
            }
            sets.resize(done + 30, HashSet::new());
            let state = first.state(EmitTo::All)?;
            let of = (done..done + state[0].len()).collect::<Vec<_>>();
            last.merge_batch(&state, &of, done + 30)?;
            for groups in [11, 1, 0, 98] {
                let given = last.evaluate(EmitTo::First(groups))?;
                counts.extend_from_slice(
                    given.as_primitive::<arrow::datatypes::Int64Type>().values(),
                );
            }
            for emit in [EmitTo::First(3), EmitTo::All] {
                let given = last.evaluate(emit)?;
                counts.extend_from_slice(
                    given.as_primitive::<arrow::datatypes::Int64Type>().values(),
                );
            }
            let sets = sets.iter().map(|set| set.len() as i64).collect::<Vec<_>>();
            assert_eq!(counts, sets, "{}", empty.data_type());
            assert!(sets.len() > 120 && sets.iter().any(|n| *n > 20));
        }
        Ok(())
    }

    /// What is equal without being the same (30 days and a month) keeps an accumulator for each group.
    #[test]
    fn others_keep_their_own() -> Result<()> {
        let span = DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano);
        assert!(accumulator_of(&span)?.is_none());
        Ok(())
    }

    fn accumulator_of(t: &DataType) -> Result<Option<Box<dyn GroupsAccumulator>>> {
        let schema = Arc::new(Schema::new(vec![Field::new("x", t.clone(), true)]));
        let count = AggregateExprBuilder::new(count_udaf(), vec![col("x", &schema)?]);
        distinct_counts(&count.schema(schema).alias("n").distinct().build()?)
    }
}
