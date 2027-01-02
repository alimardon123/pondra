//! `sum` of a DECIMAL(38, s), checked: past 38 digits it refuses (22003), where DataFusion's i128 sums wrap round. Only the answer's
//! type DECIMAL(38, s) comes here: a narrower one would need 10^10 rows to pass its digits, and `checked` says which sums are sent
//! here. The partial state stays DataFusion's own (one DECIMAL(38, s) column), so a partial sum past 38 digits cannot be carried
//! and is refused where it is made.
use crate::checked::{counted, magnitude, over, MOST, TOO_WIDE};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Decimal128Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute;
use datafusion::arrow::datatypes::{i256, Decimal128Type};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{Accumulator, EmitTo, GroupsAccumulator};
use std::sync::Arc;

/// A sum below this is no wrapped i128 and has 38 digits or fewer (2¹²⁶ is under 10³⁸): a batch whose values can sum to no more
/// than this in absolute value is added as an i128.
const NARROW: u128 = 1 << 126;

/// More than any sum of `xs`'s values in absolute value: their magnitude times their count. Saturating: a plain product wraps
/// round to a small number, which would say "fits".
fn reach(xs: &Decimal128Array) -> u128 {
    magnitude(xs).saturating_mul(xs.len() as u128)
}

/// Whether `xs`' values can be added up as an i128, in any order.
pub(crate) fn fits(xs: &Decimal128Array) -> bool { reach(xs) < NARROW }

/// A sum as the answer's i128, if it has 38 digits or fewer; past them it is refused (22003, `TOO_WIDE`).
pub(crate) fn answer(sum: i256) -> Result<i128> {
    match sum.to_i128() {
        Some(x) if x.unsigned_abs() < MOST => Ok(x),
        _ => Err(over(TOO_WIDE)),
    }
}

/// One DECIMAL(38, s) sum (no GROUP BY, or a window's frame): its values are added in 256 bits, so only the answer is refused,
/// whatever the rows' order. `count` is the rows that are not NULL, less those retracted, so a frame whose rows have all left it
/// is NULL, as a sum of none is.
#[derive(Debug)]
pub(crate) struct Total {
    sum: i256,
    count: u64,
    scale: i8,
}

impl Total {
    pub(crate) fn new(scale: i8) -> Self {
        Total { sum: i256::ZERO, count: 0, scale }
    }

    /// Adds `xs`' values, or takes them out when `retract`. A batch that cannot pass NARROW is summed as an i128; any other has
    /// each of its values added as an i256.
    fn add(&mut self, xs: &ArrayRef, retract: bool) {
        let xs = xs.as_primitive::<Decimal128Type>();
        let n = (xs.len() - xs.null_count()) as u64;
        let part = match fits(xs) {
            true => i256::from_i128(compute::sum(xs).unwrap_or(0)),
            false => xs.iter().flatten().fold(i256::ZERO, |s, x| s + i256::from_i128(x)),
        };
        match retract {
            true => {
                self.sum -= part;
                self.count = self.count.saturating_sub(n);
            }
            false => {
                self.sum += part;
                self.count += n;
            }
        }
    }

    /// The answer: NULL when no row is left, else the sum checked.
    fn value(&self) -> Result<ScalarValue> {
        let x = match self.count {
            0 => None,
            _ => Some(answer(self.sum)?),
        };
        Ok(ScalarValue::Decimal128(x, 38, self.scale))
    }
}

impl Accumulator for Total {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], false);
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.add(&states[0], false); // (each partial sum counts as one row: only whether there is any is read)
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], true);
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.value()?])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.value()
    }
    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// DataFusion's grouped DECIMAL sum (fast) while no group's sum can pass NARROW. Then the inner's sums move into `wide`, each
/// group's in 256 bits, and stay there: the inner is given no more batches. `most` bounds every group's sum in absolute value
/// (the sum of each batch's reach), and is reset when the inner is emptied.
pub(crate) struct Groups {
    inner: Box<dyn GroupsAccumulator>,
    most: u128,
    wide: Option<Wide>,
    scale: i8,
}

/// Each group's sum in 256 bits, and whether the group has a value (NULL where it has none).
#[derive(Debug, Default)]
struct Wide {
    sums: Vec<i256>,
    seen: Vec<bool>,
}

impl Groups {
    pub(crate) fn new(inner: Box<dyn GroupsAccumulator>, scale: i8) -> Self {
        Groups { inner, most: 0, wide: None, scale }
    }

    /// Whether the inner still takes a batch of `xs` (its sums stay under NARROW). Else the inner's sums go wide first.
    fn narrow(&mut self, xs: &Decimal128Array) -> Result<bool> {
        if self.wide.is_some() {
            return Ok(false);
        }
        self.most = self.most.saturating_add(reach(xs));
        if self.most < NARROW {
            return Ok(true);
        }
        // (the inner's state has each group's sum so far, as an i128 that cannot have wrapped; NULL where a group has no value)
        let [state]: [ArrayRef; 1] = self.inner.state(EmitTo::All)?.try_into().map_err(|_| DataFusionError::Internal("a DECIMAL sum has one state column".into()))?;
        let sums = state.as_primitive::<Decimal128Type>();
        self.wide = Some(Wide { sums: sums.iter().map(|x| x.map_or(i256::ZERO, i256::from_i128)).collect(), seen: sums.iter().map(|x| x.is_some()).collect() });
        Ok(false)
    }

    /// Adds `xs`' counted rows (`counted`: not NULL, and kept by the filter) to their groups in 256 bits, each group marked seen.
    fn add(&mut self, xs: &Decimal128Array, groups: &[usize], filter: Option<&BooleanArray>, total: usize) {
        let Some(w) = self.wide.as_mut() else { return };
        w.sums.resize(total, i256::ZERO);
        w.seen.resize(total, false);
        for r in counted(xs, filter).set_indices() {
            let g = groups[r];
            w.sums[g] += i256::from_i128(xs.value(r));
            w.seen[g] = true;
        }
    }

    /// The wide sums of `emit_to`'s groups, each as its answer, NULL where the group has no value: a DECIMAL(38, s) array.
    fn take_wide(&mut self, emit_to: EmitTo) -> Result<Decimal128Array> {
        let w = self.wide.as_mut().ok_or_else(|| DataFusionError::Internal("a DECIMAL sum has no wide sums".into()))?;
        let sums = emit_to.take_needed(&mut w.sums);
        let seen = emit_to.take_needed(&mut w.seen);
        let values = sums.iter().zip(&seen).map(|(&s, &v)| if v { answer(s) } else { Ok(0) }).collect::<Result<Vec<i128>>>()?;
        Ok(Decimal128Array::new(values.into(), Some(NullBuffer::from(seen))).with_precision_and_scale(38, self.scale)?)
    }
}

impl GroupsAccumulator for Groups {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        let xs = values[0].as_primitive::<Decimal128Type>();
        if self.narrow(xs)? {
            return self.inner.update_batch(values, groups, filter, total);
        }
        self.add(xs, groups, filter, total);
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        let xs = states[0].as_primitive::<Decimal128Type>();
        if self.narrow(xs)? {
            return self.inner.merge_batch(states, groups, total);
        }
        self.add(xs, groups, None, total);
        Ok(())
    }
    /// Each row its own group's state (a partial aggregate that stops grouping): the inner's, as a sum of one row.
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, filter)
    }
    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        if self.wide.is_none() {
            if emit_to == EmitTo::All {
                self.most = 0;
            }
            return self.inner.evaluate(emit_to);
        }
        Ok(Arc::new(self.take_wide(emit_to)?) as ArrayRef)
    }
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        if self.wide.is_none() {
            if emit_to == EmitTo::All {
                self.most = 0;
            }
            return self.inner.state(emit_to);
        }
        Ok(vec![Arc::new(self.take_wide(emit_to)?) as ArrayRef])
    }
    fn size(&self) -> usize {
        self.inner.size() + self.wide.as_ref().map_or(0, |w| w.sums.capacity() * size_of::<i256>() + w.seen.capacity())
    }
}

#[cfg(test)]
mod tests {
    use crate::checked::tests::rows;
    use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, Decimal128Array};
    use datafusion::arrow::datatypes::{i256, DataType, Decimal128Type, Field, FieldRef, Schema};
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::function::AccumulatorArgs;
    use datafusion::logical_expr::{AggregateUDFImpl, EmitTo, GroupsAccumulator};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// 38 nines, the most a DECIMAL(38, s) holds.
    const M: i128 = 10i128.pow(38) - 1;

    /// `x` as a DECIMAL(38, 0) literal (a string cast: a 38-digit integer literal is not one).
    fn dec(x: i128) -> String {
        format!("CAST('{x}' AS DECIMAL(38, 0))")
    }

    fn session(partitions: usize) -> SessionContext {
        crate::engine::session(SessionConfig::new().with_target_partitions(partitions), Arc::new(RuntimeEnv::default()))
    }

    #[tokio::test]
    async fn a_sum_past_38_digits_is_refused() {
        let halves = format!("(SELECT 1 AS k, {} AS d, {} AS e UNION ALL SELECT 2, {}, {}) v", dec(M), dec(M), dec(M - 1), dec(M - 1));
        let shapes = [
            format!("SELECT sum(d) FROM {halves}"),
            format!("SELECT k > 0, sum(d) FROM {halves} GROUP BY k > 0"),
            format!("SELECT sum(d) OVER () FROM {halves}"),
            format!("SELECT sum(d) OVER (ORDER BY k) FROM {halves}"),
            format!("SELECT sum(DISTINCT d), sum(DISTINCT e) FROM {halves}"),
        ];
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for partitions in [1, 4] {
            let ctx = session(partitions);
            for sql in &shapes {
                match rows(&ctx, sql).await {
                    Err(e) if crate::codes::of(&e) == "22003" => {}
                    got => wrong.push(format!("{partitions} partition(s), {sql}: {got:?}")),
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[tokio::test]
    async fn a_sum_of_m_minus_m_and_m_minus_2_is_answered_in_every_shape_but_a_running_one() {
        let one = format!("(VALUES (1, {}), (2, {}), (3, {})) v(k, d)", dec(M), dec(-M), dec(M - 2));
        let m2 = (M - 2).to_string();
        let cases: Vec<(String, Vec<String>)> = vec![
            (format!("SELECT sum(d) FROM {one}"), vec![m2.clone()]),
            (format!("SELECT g, sum(d) FROM (SELECT k - k AS g, d FROM {one}) x GROUP BY g"), vec![format!("0,{m2}")]),
            (format!("SELECT sum(d) OVER () FROM {one} ORDER BY k"), vec![m2.clone(), m2.clone(), m2.clone()]),
            // (a running sum: M, then 0, then M - 2)
            (format!("SELECT sum(d) OVER (ORDER BY k) FROM {one} ORDER BY k"), vec![M.to_string(), "0".to_string(), m2.clone()]),
            (format!("SELECT sum(DISTINCT d), sum(DISTINCT e) FROM (SELECT d, d AS e FROM {one}) x"), vec![format!("{m2},{m2}")]),
        ];
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for partitions in [1, 4] {
            let ctx = session(partitions);
            for (sql, want) in &cases {
                match rows(&ctx, sql).await {
                    Ok(got) if &got == want => {}
                    got => wrong.push(format!("{partitions} partition(s), {sql}: {got:?}, not {want:?}")),
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[tokio::test]
    async fn nulls_filters_and_frames_answer_as_they_do_without_the_check() {
        let five = dec(5);
        let cases: Vec<(String, Vec<String>)> = vec![
            (
                format!("SELECT k, sum(d) FROM (VALUES (1, CAST(NULL AS DECIMAL(38, 0))), (1, CAST(NULL AS DECIMAL(38, 0))), (2, {five})) v(k, d) GROUP BY k ORDER BY k"),
                vec!["1,NULL".to_string(), "2,5".to_string()],
            ),
            (format!("SELECT sum(d) FILTER (WHERE false) FROM (VALUES ({five})) v(d)"), vec!["NULL".to_string()]),
            // (1 PRECEDING: M, then M + -M, then -M + 5)
            (
                format!("SELECT sum(d) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1, {}), (2, {}), (3, {five})) v(k, d) ORDER BY k", dec(M), dec(-M)),
                vec![M.to_string(), "0".to_string(), (-M + 5).to_string()],
            ),
        ];
        let mut wrong = Vec::new(); // (every case's mismatch, at once)
        for partitions in [1, 4] {
            let ctx = session(partitions);
            for (sql, want) in &cases {
                match rows(&ctx, sql).await {
                    Ok(got) if &got == want => {}
                    got => wrong.push(format!("{partitions} partition(s), {sql}: {got:?}, not {want:?}")),
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// DataFusion's grouped DECIMAL sum, as `checked` makes it for a DECIMAL(38, 2) answer.
    fn inner(scale: i8) -> Box<dyn GroupsAccumulator> {
        let schema = Schema::empty();
        let return_field: FieldRef = Arc::new(Field::new("sum", DataType::Decimal128(38, scale), true));
        let args = AccumulatorArgs {
            return_field,
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "sum",
            is_distinct: false,
            exprs: &[],
            expr_fields: &[],
        };
        sum_udaf().inner().create_groups_accumulator(args).unwrap()
    }

    /// The answers the model says for `items` (each group's sum, NULL where it has no value): None where one is past 38 digits.
    fn expected(items: &[Option<i256>]) -> Option<Vec<Option<i128>>> {
        items
            .iter()
            .map(|s| match s {
                None => Some(None),
                Some(s) => s.to_i128().filter(|x| x.unsigned_abs() < super::MOST).map(Some),
            })
            .collect()
    }

    /// `Groups` over batches of 64 rows and 1 to 40 groups from a fixed seed: NULLs, and a filter with NULLs on every other batch.
    /// The first ten batches are 10²⁰ in size, the rest up to 10³⁶ of either sign, so it goes wide between batches. Then
    /// `state(First(7))` (or all) and `evaluate(All)` answer what i256 sums added by hand say (or refuse, where one is past 38 digits).
    #[test]
    fn groups_go_wide_between_batches_and_answer_what_i256_sums_say() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..5 {
            let groups_n = 1 + (next() % 40) as usize;
            let mut g = super::Groups::new(inner(2), 2);
            let mut model: Vec<Option<i256>> = vec![None; groups_n];
            for b in 0..25 {
                let (mut xs, mut gs, mut keep) = (Vec::new(), Vec::new(), Vec::new());
                for _ in 0..64 {
                    let mag = match b < 10 {
                        true => (next() as i128) % 10i128.pow(20),
                        false => ((next() % 10u64.pow(18)) as i128) * ((next() % 10u64.pow(18)) as i128),
                    };
                    let v = if next() % 2 == 0 { -mag } else { mag };
                    xs.push((next() % 7 != 0).then_some(v));
                    gs.push((next() % groups_n as u64) as usize);
                    keep.push(match next() % 5 {
                        0 => None,
                        1 => Some(false),
                        _ => Some(true),
                    });
                }
                let filtered = b % 2 == 0;
                for ((x, &gi), k) in xs.iter().zip(&gs).zip(&keep) {
                    if let Some(x) = x {
                        if !filtered || *k == Some(true) {
                            *model[gi].get_or_insert(i256::ZERO) += i256::from_i128(*x);
                        }
                    }
                }
                let values: ArrayRef = Arc::new(Decimal128Array::from(xs).with_precision_and_scale(38, 2).unwrap());
                let filter = filtered.then(|| BooleanArray::from(keep));
                g.update_batch(&[values], &gs, filter.as_ref(), groups_n).unwrap();
            }
            assert!(g.wide.is_some(), "the sums never went wide");

            let first = groups_n.min(7);
            let state = g.state(EmitTo::First(first));
            match expected(&model[..first]) {
                Some(want) => {
                    let state = state.unwrap();
                    assert_eq!(state[0].as_primitive::<Decimal128Type>().iter().collect::<Vec<_>>(), want, "state(First({first})) of {groups_n} groups");
                }
                None => assert!(state.is_err(), "state(First({first})) of {groups_n} groups answered a sum past 38 digits"),
            }
            let rest = g.evaluate(EmitTo::All);
            match expected(&model[first..]) {
                Some(want) => {
                    let rest = rest.unwrap();
                    assert_eq!(rest.as_primitive::<Decimal128Type>().iter().collect::<Vec<_>>(), want, "evaluate(All) of {groups_n} groups");
                }
                None => assert!(rest.is_err(), "evaluate(All) of {groups_n} groups answered a sum past 38 digits"),
            }
        }
    }
}
