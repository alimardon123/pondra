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
use datafusion::common::NullEquality;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::filter_pushdown::{ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// A shuffled hash join whose build side's keys may filter its probe side's scans: the exchange below each side. Their
/// key expressions are those exchanges' hash expressions, in the join's `on` order on both.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Join {
    pub build: usize,
    pub probe: usize,
}

/// The joins below `region` (what the nodes run) whose sides are both shuffled by key, and that DataFusion would let
/// filter their probe side by their build keys (`allowed`). `exchange(p)`: which exchange `p` is, if it is one, and
/// whether it hashes (as `skew::joins` takes it).
pub(crate) fn joins(region: &Arc<dyn ExecutionPlan>, exchange: &dyn Fn(&Arc<dyn ExecutionPlan>) -> Option<(usize, bool)>) -> Vec<Join> {
    let mut out = vec![];
    let hashed = |c: &Arc<dyn ExecutionPlan>| exchange(c).filter(|x| x.1).map(|x| x.0);
    let _ = datafusion::common::tree_node::TreeNode::apply(region, |p| {
        if let Some(j) = p.downcast_ref::<HashJoinExec>() {
            if let (Some(build), Some(probe), PartitionMode::Partitioned, true) = (hashed(j.left()), hashed(j.right()), *j.partition_mode(), allowed(j)) {
                out.push(Join { build, probe });
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    out
}

/// Whether join `j` may filter its probe side by its build keys: DataFusion's own rule for its dynamic filter (the ON
/// clause's: a predicate on the probe side may go below it; a null-aware join with a nullable build key never), and
/// only where a null key matches nothing (the filter drops nulls).
pub(crate) fn allowed(j: &HashJoinExec) -> bool {
    let nullable = j.on().iter().any(|(build, _)| build.nullable(&j.left().schema()).unwrap_or(true));
    j.join_type().on_lr_is_preserved().1 && !(j.null_aware && nullable) && j.null_equality() == NullEquality::NullEqualsNothing
}

/// The top of a probe side's step: it offers its join's merged filter to the scans below it, in DataFusion's Post phase
/// of filter pushdown, as a join offers its own (`offered`), and keeps back the rows that pass none of it itself, so
/// what a scan couldn't prune (a row group whose keys span the build's) is still not shuffled.
#[derive(Debug)]
pub(crate) struct OfferExec {
    input: Arc<dyn ExecutionPlan>,
    filter: Arc<DynamicFilterPhysicalExpr>,
}

/// `top` with `filter` offered to its scans (pushed down once, by DataFusion's own rule, under `config`).
pub(crate) fn offered(top: Arc<dyn ExecutionPlan>, filter: Arc<DynamicFilterPhysicalExpr>, config: &datafusion::common::config::ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    let offer: Arc<dyn ExecutionPlan> = Arc::new(OfferExec { input: top, filter });
    Ok(datafusion::physical_optimizer::filter_pushdown::FilterPushdown::new_post_optimization().optimize(offer, config)?)
}

impl DisplayAs for OfferExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "OfferExec: filter={}", self.filter)
    }
}

impl ExecutionPlan for OfferExec {
    fn name(&self) -> &str { "OfferExec" }
    fn properties(&self) -> &Arc<PlanProperties> { self.input.properties() }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![&self.input] }
    fn maintains_input_order(&self) -> Vec<bool> { vec![true] }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion>) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(OfferExec { input: children[0].clone(), filter: self.filter.clone() }))
    }
    fn execute(&self, partition: usize, ctx: Arc<datafusion::execution::TaskContext>) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        let (rows, filter) = (self.input.execute(partition, ctx)?, self.filter.clone());
        let schema = rows.schema();
        // (read for each batch: steps at once, the keys may come while it runs, `spmd::told`)
        let kept = futures::StreamExt::map(rows, move |b| {
            let (b, now) = (b?, filter.current()?);
            match now.downcast_ref::<datafusion::physical_expr::expressions::Literal>().is_some_and(|l| l.value() == &ScalarValue::Boolean(Some(true))) {
                true => Ok(b), // (nothing to keep back: no filter, or its build side isn't in yet)
                false => datafusion::physical_plan::filter::batch_filter(&b, &now),
            }
        });
        Ok(Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, kept)))
    }
    fn gather_filters_for_pushdown(&self, phase: FilterPushdownPhase, parent_filters: Vec<Arc<dyn PhysicalExpr>>, _: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<FilterDescription> {
        let child = ChildFilterDescription::from_child(&parent_filters, &self.input)?;
        let child = match phase {
            FilterPushdownPhase::Post => child.with_self_filter(self.filter.clone() as Arc<dyn PhysicalExpr>),
            _ => child,
        };
        Ok(FilterDescription::new().with_child(child))
    }
    fn handle_child_pushdown_result(&self, _: FilterPushdownPhase, result: ChildPushdownResult, _: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(result))
    }
}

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
pub(crate) struct Keys {
    bounds: Vec<(MinAccumulator, MaxAccumulator)>,
    list: Option<Vec<ArrayRef>>,
    bytes: usize,
    cap: usize,
}

impl Keys {
    /// None hashed yet, of key columns of `types`, listing keys up to `cap` bytes.
    pub(crate) fn new(types: &[datafusion::arrow::datatypes::DataType], cap: usize) -> Result<Keys> {
        let bounds = types.iter().map(|t| Ok((MinAccumulator::try_new(t)?, MaxAccumulator::try_new(t)?))).collect::<Result<_>>()?;
        Ok(Keys { bounds, list: (types.len() == 1 && cap > 0).then(Vec::new), bytes: 0, cap })
    }

    /// The key columns of a batch it hashed.
    pub(crate) fn add(&mut self, columns: &[ArrayRef]) -> Result<()> {
        for ((min, max), c) in self.bounds.iter_mut().zip(columns) {
            min.update_batch(std::slice::from_ref(c))?;
            max.update_batch(std::slice::from_ref(c))?;
        }
        if let (Some(list), [c]) = (self.list.as_mut(), columns) {
            // (its keys copied out, nulls left: a batch's column may hold a buffer far bigger than its rows, a filter's or
            // a coalescer's, that would count against the cap and be kept alive with it)
            let valid = datafusion::arrow::array::UInt32Array::from_iter_values((0..c.len()).filter(|&i| c.is_valid(i)).map(|i| i as u32));
            let kept = datafusion::arrow::compute::take(c.as_ref(), &valid, None)?;
            self.bytes += kept.get_array_memory_size();
            match self.bytes <= self.cap {
                true => list.push(kept),
                false => self.list = None, // (too many to list: the bounds alone)
            }
        }
        Ok(())
    }

    /// Another member's, for the same join: the bounds of both, and both lists while together they stay under the cap.
    pub(crate) fn merge(&mut self, other: Keys) -> Result<()> {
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
    /// key between its least and greatest value, and in the list when there is one of at most `distinct` keys (the
    /// shapes DataFusion's pruning knows: not BETWEEN, not a struct IN; its own cap on an in-list's keys). False when no
    /// key was hashed on any member: no probe row can match.
    pub(crate) fn filter(&mut self, probe: &[Arc<dyn PhysicalExpr>], schema: &Schema, distinct: usize) -> Result<Arc<dyn PhysicalExpr>> {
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
            let mut keys = std::collections::HashSet::new();
            for a in list {
                for i in (0..a.len()).filter(|&i| a.is_valid(i)) {
                    keys.insert(ScalarValue::try_from_array(a, i)?);
                }
                if keys.len() > distinct {
                    break;
                }
            }
            if !keys.is_empty() && keys.len() <= distinct {
                let mut keys: Vec<ScalarValue> = keys.into_iter().collect();
                keys.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)); // (the same filter on every member, run after run)
                parts.push(Arc::new(InListExpr::try_new_from_array(key.clone(), ScalarValue::iter_to_array(keys)?, false, schema)?));
            }
        }
        Ok(parts.into_iter().reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::And, b)) as Arc<dyn PhysicalExpr>).unwrap_or_else(|| lit(true)))
    }

    /// As the wire carries it. None where a value has no encoding (a type without an order there): no filter then.
    pub(crate) fn sent(&mut self) -> Result<Option<Sent>> {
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
    pub(crate) fn from_sent(sent: &Sent, types: &[DataType], cap: usize) -> Result<Option<Keys>> {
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
        let filter = one.filter(&key, &schema, 150).unwrap();
        assert_eq!(passes(&filter, &[4, 5, 6, 7, 9, 10]), [false, true, false, true, true, false], "in the bounds and in the list");
        // More distinct keys than an in-list may hold: the bounds alone.
        let mut many = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        many.add(&[ints(&[Some(5), Some(9), Some(7)])]).unwrap();
        assert_eq!(passes(&many.filter(&key, &schema, 2).unwrap(), &[6]), [true]);
        // Over the cap, the bounds alone: 6 passes (rows that pass and match nothing stay correct: the join drops them).
        let (mut one, mut two) = (Keys::new(&[DataType::Int64], 1).unwrap(), Keys::new(&[DataType::Int64], 1).unwrap());
        one.add(&[ints(&[Some(5), Some(9)])]).unwrap();
        two.add(&[ints(&[Some(7)])]).unwrap();
        one.merge(two).unwrap();
        let filter = one.filter(&key, &schema, 150).unwrap();
        assert_eq!(passes(&filter, &[4, 5, 6, 9, 10]), [false, true, true, true, false]);
        // A few keys whose batch holds a buffer far bigger than its rows (a filter's or a coalescer's): listed all the same.
        let big = ints(&(0..100_000).map(Some).collect::<Vec<_>>());
        let mut few = Keys::new(&[DataType::Int64], 1024).unwrap();
        few.add(&[big.slice(500, 3)]).unwrap();
        few.add(&[big.slice(900, 1)]).unwrap();
        assert_eq!(passes(&few.filter(&key, &schema, 150).unwrap(), &[500, 501, 503, 900]), [true, true, false, true]);
        // Nothing hashed on any member, or only nulls: no probe row passes.
        assert_eq!(passes(&Keys::new(&[DataType::Int64], 1 << 20).unwrap().filter(&key, &schema, 150).unwrap(), &[1, 2]), [false, false]);
        let mut nulls = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        nulls.add(&[ints(&[None])]).unwrap();
        assert_eq!(passes(&nulls.filter(&key, &schema, 150).unwrap(), &[1]), [false]);
    }

    #[test]
    fn a_join_may_filter_its_probe_side_where_datafusion_lets_its_own_filter_go() {
        use datafusion::common::JoinType::*;
        let mut config = datafusion::common::config::ConfigOptions::new();
        config.optimizer.enable_join_dynamic_filter_pushdown = true;
        let mut seen = 0;
        for nullable in [false, true] {
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, nullable)]));
            let side = || Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema.clone())) as Arc<dyn ExecutionPlan>;
            for t in [Inner, Left, Right, Full, LeftSemi, RightSemi, LeftAnti, RightAnti, LeftMark, RightMark] {
                for null_aware in [false, true] {
                    let on = vec![(col("k", &schema).unwrap(), col("k", &schema).unwrap())];
                    // (DataFusion makes null-aware joins of some types only: the others aren't planned, so not asked)
                    let Ok(j) = HashJoinExec::try_new(side(), side(), on, None, &t, None, PartitionMode::Partitioned, NullEquality::NullEqualsNothing, null_aware) else { continue };
                    let theirs = !j.gather_filters_for_pushdown(FilterPushdownPhase::Post, vec![], &config).unwrap().self_filters()[1].is_empty();
                    assert_eq!(allowed(&j), theirs, "{t:?}, null-aware {null_aware}, nullable {nullable}");
                    seen += 1;
                }
            }
        }
        assert!(seen >= 20, "every join type, both ways");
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
        let filter = back.filter(&[col("k", &schema).unwrap()], &schema, 150).unwrap();
        assert_eq!(passes(&filter, &[5, 7, 9]), [true, false, true]);
        // Nothing hashed goes as no bounds, and comes back as nothing hashed.
        let mut none = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        let sent = none.sent().unwrap().unwrap();
        assert_eq!(sent.bounds, vec![None]);
        let mut back = Keys::from_sent(&sent, &[DataType::Int64], 1 << 20).unwrap().unwrap();
        assert_eq!(passes(&back.filter(&[col("k", &schema).unwrap()], &schema, 150).unwrap(), &[1]), [false]);
    }

    #[test]
    fn a_key_of_two_columns_is_filtered_by_each_column_s_bounds_and_not_listed() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Utf8, true)]);
        let mut keys = Keys::new(&[DataType::Int64, DataType::Utf8], 1 << 20).unwrap();
        keys.add(&[ints(&[Some(3), Some(1)]), Arc::new(StringArray::from(vec!["m", "c"]))]).unwrap();
        assert!(keys.list.is_none(), "an in-list takes one expression");
        assert_eq!(keys.bounds().unwrap(), vec![(ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(3))), (ScalarValue::from("c"), ScalarValue::from("m"))]);
        let filter = keys.filter(&[col("a", &schema).unwrap(), col("b", &schema).unwrap()], &schema, 150).unwrap();
        let batch = RecordBatch::try_new(Arc::new(schema), vec![ints(&[Some(2), Some(2), Some(4)]), Arc::new(StringArray::from(vec!["d", "z", "d"]))]).unwrap();
        let out = filter.evaluate(&batch).unwrap().into_array(3).unwrap();
        assert_eq!(out.as_any().downcast_ref::<BooleanArray>().unwrap(), &BooleanArray::from(vec![true, false, false]));
    }
}
