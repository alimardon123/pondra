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
//! A CASE whose conditions compare columns and values, and whose results are columns and
//! values: each condition is worked out for the whole batch, then each row's result picked.
//!
//! DataFusion works out a condition for the rows that no one before it took, so that `CASE
//! WHEN b <> 0 THEN a / b END` divides by no zero: it copies those rows of each column, once
//! a condition, and merges the results from pieces of a row or two. Nothing here can fail, and
//! comparing all the rows of a column costs less than copying most of them.

use super::{CaseBody, WhenThen};
use crate::PhysicalExpr;
use crate::expressions::{
    BinaryExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow::buffer::BooleanBuffer;
use arrow::compute::{concat, filter_record_batch, interleave, take};
use arrow::datatypes::DataType;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{ColumnarValue, Operator};
use std::sync::Arc;

/// Whether `body` is such a CASE.
pub(super) fn takes(body: &CaseBody) -> bool {
    body.expr.is_none()
        && body.when_then_expr.iter().all(|(when, _)| compares(when))
        && results(body).all(|result| result.is::<Column>() || result.is::<Literal>())
}

fn results(body: &CaseBody) -> impl Iterator<Item = &Arc<dyn PhysicalExpr>> {
    let then = body.when_then_expr.iter().map(|(_, then)| then);
    then.chain(&body.else_expr)
}

fn compares(expr: &Arc<dyn PhysicalExpr>) -> bool {
    use Operator::*;
    let compared = match expr.downcast_ref::<BinaryExpr>() {
        Some(binary) => matches!(
            binary.op(),
            Eq | NotEq
                | Lt
                | LtEq
                | Gt
                | GtEq
                | IsDistinctFrom
                | IsNotDistinctFrom
                | And
                | Or
        ),
        None => {
            expr.is::<Column>()
                || expr.is::<Literal>()
                || expr.is::<NotExpr>()
                || expr.is::<IsNullExpr>()
                || expr.is::<IsNotNullExpr>()
        }
    };
    compared && expr.children().into_iter().all(compares)
}

/// The values of `body`, one that `takes` is true of, for `batch`.
pub(super) fn picked(
    body: &CaseBody,
    batch: &RecordBatch,
    data_type: &DataType,
) -> Result<ColumnarValue> {
    let picks = picks(&body.when_then_expr, batch)?;
    let mut results = results(body)
        .map(|result| match result.evaluate(batch)? {
            value if value.data_type() == *data_type => Ok(value),
            value => value.cast_to(data_type, None),
        })
        .collect::<Result<Vec<_>>>()?;
    if body.else_expr.is_none() {
        results.push(ColumnarValue::Scalar(ScalarValue::try_new_null(data_type)?));
    }
    if let Some(first) = picks.first()
        && picks.iter().all(|pick| pick == first)
    {
        return Ok(results.swap_remove(*first as usize));
    }
    let one = results
        .iter()
        .map(|r| matches!(r, ColumnarValue::Scalar(_)));
    let one = one.collect::<Vec<_>>(); // (a value's array is of one row, a column's of the batch's)
    let arrays = results.iter().map(|result| result.to_array(1));
    let arrays = arrays.collect::<Result<Vec<_>>>()?;
    let arrays = arrays
        .iter()
        .map(|a| a.as_ref())
        .collect::<Vec<&dyn Array>>();
    let values = if one.iter().all(|one| *one) {
        take(&concat(&arrays)?, &UInt32Array::from(picks), None)?
    } else {
        let at = picks.iter().enumerate().map(|(row, pick)| {
            let pick = *pick as usize;
            (pick, if one[pick] { 0 } else { row })
        });
        interleave(&arrays, &at.collect::<Vec<_>>())?
    };
    Ok(ColumnarValue::Array(values))
}

/// The first of the conditions that is true for each row; how many there are where none is.
fn picks(whens: &[WhenThen], batch: &RecordBatch) -> Result<Vec<u32>> {
    let rows = batch.num_rows();
    let (mut picks, mut left) = (vec![0; rows], BooleanBuffer::new_set(rows));
    for (n, (when, _)) in whens.iter().enumerate() {
        match when.evaluate(batch)? {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => break,
            ColumnarValue::Scalar(_) => {}
            ColumnarValue::Array(when) => {
                let when = as_boolean_array(&when)?;
                let when = match when.nulls() {
                    Some(nulls) => when.values() & nulls.inner(),
                    None => when.values().clone(),
                };
                left = &left & &!&when;
            }
        }
        // (a row's pick is as many as the conditions that left it)
        let words = left.bit_chunks();
        for (picks, word) in picks.chunks_mut(64).zip(words.iter_padded()) {
            for (row, pick) in picks.iter_mut().enumerate() {
                *pick += (word >> row & 1) as u32;
            }
        }
        let (few, rest) = (left.count_set_bits(), &whens[n + 1..]);
        if few == 0 {
            break;
        }
        // (where few rows are left for more than one condition, those are copied after all)
        if few < rows / 8 && rest.len() > 1 {
            let left = BooleanArray::from(left);
            let of_left = self::picks(rest, &filter_record_batch(batch, &left)?)?;
            for (row, pick) in left.values().set_indices().zip(of_left) {
                picks[row] += pick;
            }
            return Ok(picks);
        }
    }
    Ok(picks)
}

#[cfg(test)]
mod tests {
    use super::super::{CaseExpr, EvalMethod};
    use super::*;
    use crate::expressions::{binary, col, is_null, lit, not};
    use arrow::array::{Int32Array, Int64Array, StringArray, StringViewArray};
    use arrow::datatypes::{Field, Schema};

    /// Every such CASE has the answers the way of one condition's rows at a time gives, with
    /// NULLs in the conditions and the results, conditions that are values, and no ELSE.
    #[test]
    fn a_case_is_as_one_condition_after_another() -> Result<()> {
        let rows = 1_000;
        let some = |n: i64| (n * 7919) % 1_009;
        let a = Int64Array::from_iter(
            (0..rows).map(|n| (some(n) % 11 != 3).then(|| some(n) % 10)),
        );
        let b = Int64Array::from_iter((0..rows).map(|n| (some(n) % 7 != 3).then_some(n)));
        let of = |n: i64| {
            format!(
                "{}{}",
                "a longer text ".repeat((n % 2) as usize),
                some(n) % 5
            )
        };
        let v =
            StringViewArray::from_iter((0..rows).map(|n| (n % 9 != 0).then(|| of(n))));
        let s = StringArray::from_iter((0..rows).map(|n| (n % 8 != 0).then(|| of(n))));
        let i =
            Int32Array::from_iter((0..rows).map(|n| (n % 5 != 0).then_some(n as i32)));
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(a),
            Arc::new(b),
            Arc::new(v),
            Arc::new(s),
            Arc::new(i),
        ];
        let fields = ["a", "b", "v", "s", "i"].iter().zip(&arrays);
        let fields = fields.map(|(n, a)| Field::new(*n, a.data_type().clone(), true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;

        let column = |name: &str| col(name, &schema).unwrap();
        let is = |l: &Arc<dyn PhysicalExpr>, op, r: &Arc<dyn PhysicalExpr>| {
            binary(Arc::clone(l), op, Arc::clone(r), &schema).unwrap()
        };
        let under = |n: i64| is(&column("a"), Operator::Lt, &lit(n));
        let null = || lit(ScalarValue::Boolean(None));
        let whens = [
            vec![under(3)],
            vec![under(3), under(6), under(9)],
            vec![under(100), under(3)],
            // (a tenth of the rows is left behind the second)
            vec![
                not(under(1))?,
                is_null(column("a"))?,
                is_null(column("b"))?,
                is(&column("i"), Operator::Lt, &lit(500i32)),
            ],
            vec![under(-1), under(-2)],
            vec![null(), under(5), lit(false), lit(true), under(9)],
            vec![is(
                &column("v"),
                Operator::Eq,
                &lit(ScalarValue::Utf8View(Some("3".into()))),
            )],
            vec![
                is_null(column("b"))?,
                not(under(5))?,
                is(&under(2), Operator::Or, &null()),
            ],
            vec![
                is(&column("a"), Operator::IsNotDistinctFrom, &column("b")),
                under(4),
            ],
        ];
        let view = |v: &str| lit(ScalarValue::Utf8View(Some(v.into())));
        let results = [
            vec![lit(1i64), lit(2i64), lit(ScalarValue::Int64(None))],
            vec![lit("few"), lit("some"), lit("many of them, and more")],
            vec![view("few"), column("v"), view("many of them, and more")],
            vec![column("b"), column("a"), lit(7i64)],
            vec![lit(ScalarValue::Int32(None)), column("i"), lit(7i32)],
            vec![column("s"), lit("some"), lit(ScalarValue::Utf8(None))],
        ];
        for (whens, results) in whens
            .iter()
            .flat_map(|w| results.iter().map(move |r| (w, r)))
        {
            for and_else in [true, false] {
                let mut results = results.iter().cycle().cloned();
                let when_then = whens
                    .iter()
                    .map(|w| (Arc::clone(w), results.next().unwrap()));
                let when_then = when_then.collect::<Vec<_>>();
                let case = CaseExpr::try_new(
                    None,
                    when_then,
                    and_else.then(|| results.next().unwrap()),
                )?;
                assert!(takes(&case.body), "{case}");
                for batch in [
                    batch.clone(),
                    batch.slice(65, 700),
                    batch.slice(3, 1),
                    batch.slice(9, 0),
                ] {
                    let data_type = case.data_type(&schema)?;
                    let array = |v: ColumnarValue| v.into_array(batch.num_rows());
                    let got = array(picked(&case.body, &batch, &data_type)?)?;
                    let want = array(case.body.case_when_no_expr(&batch, &data_type)?)?;
                    assert_eq!(&got, &want, "{case}");
                }
            }
        }
        let made = CaseExpr::try_new(
            None,
            vec![(under(3), lit("few")), (under(6), lit("some"))],
            None,
        )?;
        assert!(
            matches!(made.eval_method, EvalMethod::Picked(_)),
            "{:?}",
            made.eval_method
        );
        let may_fail = binary(lit(1i64), Operator::Divide, column("a"), &schema)?;
        for case in [
            CaseExpr::try_new(
                None,
                vec![(under(3), Arc::clone(&may_fail)), (under(6), lit(1i64))],
                None,
            )?,
            CaseExpr::try_new(
                None,
                vec![
                    (is(&may_fail, Operator::Eq, &lit(1i64)), lit("few")),
                    (under(6), lit("some")),
                ],
                None,
            )?,
        ] {
            assert!(!takes(&case.body), "{case}");
        }
        Ok(())
    }
}
