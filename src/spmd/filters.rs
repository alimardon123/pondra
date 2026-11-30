//! Join filters across nodes (redesign step 11, piece 11.8): what a shuffled join's build side hashed, summed up by
//! each member as it hashes it (`Keys`), merged by the coordinator into one (`Keys::merge`), and made into one filter
//! for the probe side's scans on every member (`Keys::filter`): per key column, its least and greatest value, and the
//! keys themselves while they are few. A member's own join filter never reaches a scan whose rows are shuffled (its
//! build side holds only its own partitions' keys); this one holds every member's, so it drops only probe rows that
//! can't match anywhere.
use anyhow::Result;
use base64::Engine;
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::{Accumulator, Operator};
use datafusion::physical_expr::expressions::{lit, BinaryExpr, InListExpr};
use datafusion::physical_expr::PhysicalExpr;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// A member's `Keys` as its step's reply carries them to the coordinator, and the coordinator's merge to the members:
/// each key column's least and greatest value (none: no key of it hashed), and the listed keys, every value in
/// `crate::bounds`' encoding (base64), as the catalog's file bounds are.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Sent {
    pub bounds: Vec<Option<(String, String)>>,
    #[serde(default)]
    pub list: Option<Vec<String>>,
}

fn put(v: &ScalarValue) -> Option<String> {
    crate::bounds::encode(v).map(|b| base64::engine::general_purpose::STANDARD.encode(b))
}

fn got(s: &str, t: &DataType) -> Option<ScalarValue> {
    crate::bounds::decode(&base64::engine::general_purpose::STANDARD.decode(s).ok()?, t)
}

/// What a build side hashed, by key column: the least and greatest value (nulls never match a key, so they don't
/// count), and the keys themselves while they come to at most `cap` bytes, for a one-column key only (an in-list takes
/// one expression).
pub(super) struct Keys {
    bounds: Vec<(MinAccumulator, MaxAccumulator)>,
    list: Option<Vec<ArrayRef>>,
    bytes: usize,
    cap: usize,
}

impl Keys {
    /// None hashed yet, of key columns of `types`, listing keys up to `cap` bytes.
    pub(super) fn new(types: &[datafusion::arrow::datatypes::DataType], cap: usize) -> Result<Keys> {
        let bounds = types.iter().map(|t| Ok((MinAccumulator::try_new(t)?, MaxAccumulator::try_new(t)?))).collect::<Result<_>>()?;
        Ok(Keys { bounds, list: (types.len() == 1 && cap > 0).then(Vec::new), bytes: 0, cap })
    }

    /// The key columns of a batch it hashed.
    pub(super) fn add(&mut self, columns: &[ArrayRef]) -> Result<()> {
        for ((min, max), c) in self.bounds.iter_mut().zip(columns) {
            min.update_batch(std::slice::from_ref(c))?;
            max.update_batch(std::slice::from_ref(c))?;
        }
        if let (Some(list), [c]) = (self.list.as_mut(), columns) {
            self.bytes += c.get_array_memory_size();
            match self.bytes <= self.cap {
                true => list.push(c.clone()),
                false => self.list = None, // (too many to list: the bounds alone)
            }
        }
        Ok(())
    }

    /// Another member's, for the same join: the bounds of both, and both lists while together they stay under the cap.
    pub(super) fn merge(&mut self, other: Keys) -> Result<()> {
        for ((min, max), (mut omin, mut omax)) in self.bounds.iter_mut().zip(other.bounds) {
            min.merge_batch(&[omin.evaluate()?.to_array()?])?;
            max.merge_batch(&[omax.evaluate()?.to_array()?])?;
        }
        self.bytes += other.bytes;
        self.list = match (self.list.take(), other.list) {
            (Some(mut list), Some(more)) if self.bytes <= self.cap => {
                list.extend(more);
                Some(list)
            }
            _ => None,
        };
        Ok(())
    }

    /// The filter for the probe side's key expressions `probe` (in the build side's key order), over `schema`: each
    /// key between its least and greatest value, and in the list when there is one (the shapes DataFusion's pruning
    /// knows: not BETWEEN, not a struct IN). False when no key was hashed on any member: no probe row can match.
    pub(super) fn filter(&mut self, probe: &[Arc<dyn PhysicalExpr>], schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
        let mut parts: Vec<Arc<dyn PhysicalExpr>> = vec![];
        for ((min, max), key) in self.bounds.iter_mut().zip(probe) {
            let (lo, hi) = (min.evaluate()?, max.evaluate()?);
            if lo.is_null() || hi.is_null() {
                return Ok(lit(false));
            }
            parts.push(Arc::new(BinaryExpr::new(key.clone(), Operator::GtEq, lit(lo))));
            parts.push(Arc::new(BinaryExpr::new(key.clone(), Operator::LtEq, lit(hi))));
        }
        if let (Some(list), [key]) = (&self.list, probe) {
            let all = datafusion::arrow::compute::concat(&list.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?;
            parts.push(Arc::new(InListExpr::try_new_from_array(key.clone(), all, false, schema)?));
        }
        Ok(parts.into_iter().reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::And, b)) as Arc<dyn PhysicalExpr>).unwrap_or_else(|| lit(true)))
    }

    /// As the wire carries it. None where a value has no encoding (a type without an order there): no filter then.
    pub(super) fn sent(&mut self) -> Result<Option<Sent>> {
        let mut bounds = vec![];
        for (min, max) in self.bounds.iter_mut() {
            let (lo, hi) = (min.evaluate()?, max.evaluate()?);
            bounds.push(match lo.is_null() || hi.is_null() {
                true => None,
                false => match (put(&lo), put(&hi)) {
                    (Some(lo), Some(hi)) => Some((lo, hi)),
                    _ => return Ok(None),
                },
            });
        }
        let list = match &self.list {
            Some(list) => {
                let mut keys = vec![];
                for a in list {
                    for i in (0..a.len()).filter(|&i| a.is_valid(i)) {
                        match put(&ScalarValue::try_from_array(a, i)?) {
                            Some(k) => keys.push(k),
                            None => return Ok(None),
                        }
                    }
                }
                Some(keys)
            }
            None => None,
        };
        Ok(Some(Sent { bounds, list }))
    }

    /// What the wire carried, for key columns of `types`, listing up to `cap` bytes. None where a value doesn't read as
    /// its column's type.
    pub(super) fn from_sent(sent: &Sent, types: &[DataType], cap: usize) -> Result<Option<Keys>> {
        let mut keys = Keys::new(types, cap)?;
        if sent.bounds.len() != types.len() {
            return Ok(None);
        }
        for ((min, max), (b, t)) in keys.bounds.iter_mut().zip(sent.bounds.iter().zip(types)) {
            if let Some((lo, hi)) = b {
                let (Some(lo), Some(hi)) = (got(lo, t), got(hi, t)) else { return Ok(None) };
                min.update_batch(&[lo.to_array()?])?;
                max.update_batch(&[hi.to_array()?])?;
            }
        }
        keys.list = match (&sent.list, types) {
            (Some(list), [t]) => {
                let values = list.iter().map(|k| got(k, t)).collect::<Option<Vec<_>>>();
                let Some(values) = values else { return Ok(None) };
                let array = match values.is_empty() {
                    true => datafusion::arrow::array::new_empty_array(t),
                    false => ScalarValue::iter_to_array(values)?,
                };
                keys.bytes = array.get_array_memory_size();
                (keys.bytes <= cap).then(|| vec![array])
            }
            _ => None,
        };
        Ok(Some(keys))
    }

    /// The least and greatest value of each key column, as scalars.
    #[cfg(test)]
    fn bounds(&mut self) -> Result<Vec<(ScalarValue, ScalarValue)>> {
        self.bounds.iter_mut().map(|(min, max)| Ok((min.evaluate()?, max.evaluate()?))).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_expr::expressions::col;

    fn ints(v: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(v.to_vec()))
    }

    /// Which of `k`'s values the filter lets through.
    fn passes(filter: &Arc<dyn PhysicalExpr>, k: &[i64]) -> Vec<bool> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(k.to_vec()))]).unwrap();
        let out = filter.evaluate(&batch).unwrap().into_array(batch.num_rows()).unwrap();
        let out = out.as_any().downcast_ref::<BooleanArray>().unwrap();
        (0..out.len()).map(|i| out.is_valid(i) && out.value(i)).collect()
    }

    #[test]
    fn a_build_side_s_keys_merged_over_its_members_filter_the_probe_rows_that_can_match_none() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let key = [col("k", &schema).unwrap()];
        // Two members' build sides: keys 5 and 9 on one, 7 and a null on the other; few enough to list.
        let (mut one, mut two) = (Keys::new(&[DataType::Int64], 1 << 20).unwrap(), Keys::new(&[DataType::Int64], 1 << 20).unwrap());
        one.add(&[ints(&[Some(5), Some(9)])]).unwrap();
        two.add(&[ints(&[Some(7), None])]).unwrap();
        one.merge(two).unwrap();
        assert_eq!(one.bounds().unwrap(), vec![(ScalarValue::Int64(Some(5)), ScalarValue::Int64(Some(9)))], "the nulls match no key");
        let filter = one.filter(&key, &schema).unwrap();
        assert_eq!(passes(&filter, &[4, 5, 6, 7, 9, 10]), [false, true, false, true, true, false], "in the bounds and in the list");
        // Over the cap, the bounds alone: 6 passes (rows that pass and match nothing stay correct: the join drops them).
        let (mut one, mut two) = (Keys::new(&[DataType::Int64], 1).unwrap(), Keys::new(&[DataType::Int64], 1).unwrap());
        one.add(&[ints(&[Some(5), Some(9)])]).unwrap();
        two.add(&[ints(&[Some(7)])]).unwrap();
        one.merge(two).unwrap();
        let filter = one.filter(&key, &schema).unwrap();
        assert_eq!(passes(&filter, &[4, 5, 6, 9, 10]), [false, true, true, true, false]);
        // Nothing hashed on any member, or only nulls: no probe row passes.
        assert_eq!(passes(&Keys::new(&[DataType::Int64], 1 << 20).unwrap().filter(&key, &schema).unwrap(), &[1, 2]), [false, false]);
        let mut nulls = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        nulls.add(&[ints(&[None])]).unwrap();
        assert_eq!(passes(&nulls.filter(&key, &schema).unwrap(), &[1]), [false]);
    }

    #[test]
    fn keys_go_over_the_wire_and_back_as_they_were() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let mut keys = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        keys.add(&[ints(&[Some(5), None, Some(9)])]).unwrap();
        let sent = keys.sent().unwrap().unwrap();
        assert_eq!(sent.list.as_ref().map(Vec::len), Some(2), "the null isn't listed");
        let sent: Sent = serde_json::from_str(&serde_json::to_string(&sent).unwrap()).unwrap();
        let mut back = Keys::from_sent(&sent, &[DataType::Int64], 1 << 20).unwrap().unwrap();
        assert_eq!(back.bounds().unwrap(), keys.bounds().unwrap());
        let filter = back.filter(&[col("k", &schema).unwrap()], &schema).unwrap();
        assert_eq!(passes(&filter, &[5, 7, 9]), [true, false, true]);
        // Nothing hashed goes as no bounds, and comes back as nothing hashed.
        let mut none = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        let sent = none.sent().unwrap().unwrap();
        assert_eq!(sent.bounds, vec![None]);
        let mut back = Keys::from_sent(&sent, &[DataType::Int64], 1 << 20).unwrap().unwrap();
        assert_eq!(passes(&back.filter(&[col("k", &schema).unwrap()], &schema).unwrap(), &[1]), [false]);
    }

    #[test]
    fn a_key_of_two_columns_is_filtered_by_each_column_s_bounds_and_not_listed() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Utf8, true)]);
        let mut keys = Keys::new(&[DataType::Int64, DataType::Utf8], 1 << 20).unwrap();
        keys.add(&[ints(&[Some(3), Some(1)]), Arc::new(StringArray::from(vec!["m", "c"]))]).unwrap();
        assert!(keys.list.is_none(), "an in-list takes one expression");
        assert_eq!(keys.bounds().unwrap(), vec![(ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(3))), (ScalarValue::from("c"), ScalarValue::from("m"))]);
        let filter = keys.filter(&[col("a", &schema).unwrap(), col("b", &schema).unwrap()], &schema).unwrap();
        let batch = RecordBatch::try_new(Arc::new(schema), vec![ints(&[Some(2), Some(2), Some(4)]), Arc::new(StringArray::from(vec!["d", "z", "d"]))]).unwrap();
        let out = filter.evaluate(&batch).unwrap().into_array(3).unwrap();
        assert_eq!(out.as_any().downcast_ref::<BooleanArray>().unwrap(), &BooleanArray::from(vec![true, false, false]));
    }
}
