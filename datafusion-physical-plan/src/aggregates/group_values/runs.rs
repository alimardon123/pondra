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
// Changed for Pondra: https://github.com/alimardon123/pondra, ADR-099.

//! Rows that follow one of the same group.
//!
//! A log's rows come a visitor at a time and a shop's sales a ticket at a time: 77 in 100 rows of ClickBench's table are of
//! the user of the row before, 84 in 100 of TPC-DS's sales of the same customer. Such a row's group is the last row's. It is
//! told by comparing the columns with themselves a row on, which reads no table; the rows that start a run are looked up
//! alone.

use arrow::array::{Array, ArrayRef};
use arrow::buffer::BooleanBuffer;
use arrow::compute::FilterBuilder;
use arrow::compute::kernels::cmp::not_distinct;
use datafusion_common::Result;
use datafusion_expr::EmitTo;

use crate::aggregates::group_values::GroupValues;

/// The rows of a batch that tell whether to ask all of them.
const SAMPLE: usize = 65;

/// The most batches left out after one whose rows were not in runs.
const PAUSE: usize = 32;

/// Finds the runs of batches whose rows come in some. Where few rows follow one of their group, 64 of them show it, and most
/// batches after it aren't asked.
#[derive(Default)]
pub struct RunStarts {
    /// Whether the batch before came in runs: the next one's rows are all asked, whatever its first ones are.
    met: bool,
    /// Batches to leave out before one is asked again, and how many were left out the last time.
    rest: usize,
    pause: usize,
}

impl RunStarts {
    /// Which rows start a run, where over a quarter follow one with the same values in all of `cols`.
    pub fn of(&mut self, cols: &[ArrayRef]) -> Option<BooleanBuffer> {
        let rows = cols[0].len();
        if self.rest > 0 || rows < 2 * SAMPLE {
            self.rest = self.rest.saturating_sub(1);
            return None;
        }
        let few = |starts: &BooleanBuffer| 4 * starts.count_set_bits() < 3 * starts.len();
        let sampled = || {
            let first: Vec<_> = cols.iter().map(|c| c.slice(0, SAMPLE)).collect();
            starts(&first).filter(few).is_some()
        };
        let all = (self.met || sampled()).then(|| starts(cols));
        let all = all.flatten().filter(few);
        self.met = all.is_some();
        // (even numbers: the sets of a ROLLUP come in turn, and a pause of one or three would ask the same one each time)
        self.pause = match all {
            Some(_) => 0,
            None => PAUSE.min(2 * self.pause).max(2),
        };
        self.rest = self.pause;
        all
    }
}

/// Which rows start a run: the first, and those with another value than the row before in one of `cols`. None where a
/// column's values can't be compared.
fn starts(cols: &[ArrayRef]) -> Option<BooleanBuffer> {
    let next = cols[0].len() - 1;
    let same = cols.iter().map(|c| {
        let same = not_distinct(&c.slice(1, next), &c.slice(0, next)).ok()?;
        Some(same.values().clone())
    });
    let same = same.reduce(|all, one| Some(&all? & &one?))??;
    Some(BooleanBuffer::collect_bool(next + 1, |row| {
        row == 0 || !same.value(row - 1)
    }))
}

/// The number of each row's run.
pub fn run_numbers(starts: &BooleanBuffer) -> impl Iterator<Item = usize> {
    let mut runs = 0;
    starts.iter().map(move |start| {
        runs += start as usize;
        runs - 1
    })
}

/// The first row of each run.
pub fn first_rows(starts: &BooleanBuffer, cols: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
    let first = FilterBuilder::new(&starts.clone().into())
        .optimize()
        .build();
    Ok(cols
        .iter()
        .map(|c| first.filter(c))
        .collect::<Result<_, _>>()?)
}

/// `groups`, asked for the first row of each run alone.
pub(crate) struct Runs {
    groups: Box<dyn GroupValues>,
    starts: RunStarts,
    /// The groups of a batch's first rows of runs.
    firsts: Vec<usize>,
}

impl Runs {
    pub(crate) fn new(groups: Box<dyn GroupValues>) -> Self {
        Self {
            groups,
            starts: RunStarts::default(),
            firsts: vec![],
        }
    }
}

impl GroupValues for Runs {
    fn intern(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        let Some(starts) = self.starts.of(cols) else {
            return self.groups.intern(cols, groups);
        };
        let firsts = first_rows(&starts, cols)?;
        self.groups.intern(&firsts, &mut self.firsts)?;
        groups.clear();
        groups.extend(run_numbers(&starts).map(|run| self.firsts[run]));
        Ok(())
    }

    fn size(&self) -> usize {
        self.groups.size() + self.firsts.capacity() * size_of::<usize>()
    }

    fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    fn len(&self) -> usize {
        self.groups.len()
    }

    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.groups.emit(emit_to)
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        self.groups.clear_shrink(num_rows);
        self.firsts = vec![];
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Float64Array, Int32Array, Int64Array, ListArray, StringViewArray,
    };
    use arrow::datatypes::{Field, Int64Type, Schema};

    use super::*;
    use crate::aggregates::group_values::table_of_groups;
    use crate::aggregates::order::GroupOrdering;

    /// A batch of `rows` rows in runs of up to `run`, each of one of 500 keys: whole numbers, floats, texts and lists, NULLs
    /// and both zeros among them.
    fn batch(rows: usize, run: usize, x: &mut u64) -> Vec<ArrayRef> {
        let mut keys = vec![];
        while keys.len() < rows {
            *x = (*x ^ *x << 13)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .rotate_left(29);
            let more = 1 + (*x >> 40) as usize % run;
            keys.extend(std::iter::repeat_n(*x % 500, more.min(rows - keys.len())));
        }
        let keys = || keys.iter().map(|&k| (k % 11 != 0).then_some(k));
        let zero = |k: u64| [0.0, -0.0, f64::NAN, 1.5][k as usize % 4];
        let text = |k: u64| match k % 3 {
            0 => format!("{}", k / 3),
            _ => format!("a text of more than twelve bytes, {}", k / 7),
        };
        vec![
            Arc::new(
                keys()
                    .map(|k| k.map(|k| k as i32 / 5))
                    .collect::<Int32Array>(),
            ),
            Arc::new(keys().map(|k| k.map(|k| k as i64)).collect::<Int64Array>()),
            Arc::new(keys().map(|k| k.map(zero)).collect::<Float64Array>()),
            Arc::new(keys().map(|k| k.map(text)).collect::<StringViewArray>()),
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
                keys().map(|k| k.map(|k| vec![Some(k as i64 / 9)])),
            )),
        ]
    }

    /// The groups of each batch's rows and what they hold are those of the table asked for every row.
    #[test]
    fn rows_in_runs_have_the_groups_they_had() {
        let mut x = 7;
        for of in [
            &[0, 1][..],
            &[1, 0, 3],
            &[2, 1],
            &[3, 2, 0],
            &[1, 4],
            &[4, 3],
        ] {
            let field = |(i, c): (usize, &ArrayRef)| {
                Field::new(format!("c{i}"), c.data_type().clone(), true)
            };
            let of = |rows, run, x: &mut u64| {
                let all = batch(rows, run, x);
                of.iter().map(|&c| Arc::clone(&all[c])).collect::<Vec<_>>()
            };
            let fields = of(1, 1, &mut x)
                .iter()
                .enumerate()
                .map(field)
                .collect::<Vec<_>>();
            let table = || {
                let schema = Arc::new(Schema::new(fields.clone()));
                table_of_groups(schema, &GroupOrdering::None).unwrap()
            };
            let (mut runs, mut whole) = (Runs::new(table()), table());
            let (mut ours, mut theirs, mut asked) = (vec![], vec![], 0);
            for (rows, run) in [
                (1, 1),
                (0, 1),
                (129, 9),
                (130, 9),
                (4000, 9),
                (4000, 1),
                (3000, 2),
            ]
            .into_iter()
            .chain((0..40).map(|i| (1000 + i, 6)))
            {
                let cols = of(rows, run, &mut x);
                runs.firsts.clear();
                runs.intern(&cols, &mut ours).unwrap();
                whole.intern(&cols, &mut theirs).unwrap();
                asked += !runs.firsts.is_empty() as usize;
                assert_eq!(ours, theirs, "{rows} rows in runs of {run}");
            }
            let lists = fields.iter().any(|f| f.data_type().is_nested());
            assert_eq!(asked > 30, !lists, "{asked} batches in runs");
            assert_eq!(runs.len(), whole.len());
            for emit in [EmitTo::First(100), EmitTo::All] {
                assert_eq!(runs.emit(emit).unwrap(), whole.emit(emit).unwrap());
            }
            assert!(runs.is_empty());
        }
    }
}
