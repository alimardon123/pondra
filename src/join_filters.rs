//! Join filters across nodes (redesign step 11, piece 11.8): what a shuffled join's build side hashed, summed up by
//! each member as it hashes it (`Keys`), merged by the coordinator into one (`Keys::merge`), and made into one filter
//! for the probe side's scans on every member (`Keys::filter`): per key column, its least and greatest value, and the
//! keys themselves while they are few, or a Bloom filter of them while they are many (`Bloom`). A member's own join
//! filter never reaches a scan whose rows are shuffled (its build side holds only its own partitions' keys); this one
//! holds every member's, so it drops only probe rows that can't match anywhere (and a Bloom filter's few false hits).
use anyhow::Result;
use base64::Engine;
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::{Accumulator, Operator};
use datafusion::physical_expr::expressions::{lit, BinaryExpr, InListExpr, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::snapshot_physical_expr;
use datafusion::common::NullEquality;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, DynamicFilterTracking};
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

/// The joins below `region` (what the nodes run) whose sides are both hashed by key, and that DataFusion would let
/// filter their probe side by their build keys (`allowed`). `exchange(p)`: which exchange `p` is, if it is one, and
/// whether it hashes. The probe side's rows move (`own(k)`: exchange `k` keeps each node's own keys of a table every node
/// reads whole, and sends nothing); the build side's may stay so, as every node then hashes all of its keys.
pub(crate) fn joins(region: &Arc<dyn ExecutionPlan>, exchange: &dyn Fn(&Arc<dyn ExecutionPlan>) -> Option<(usize, bool)>, own: &dyn Fn(usize) -> bool) -> Vec<Join> {
    let mut out = vec![];
    let hashed = |c: &Arc<dyn ExecutionPlan>| exchange(c).filter(|x| x.1).map(|x| x.0);
    let _ = datafusion::common::tree_node::TreeNode::apply(region, |p| {
        if let Some(j) = p.downcast_ref::<HashJoinExec>() {
            if let (Some(build), Some(probe), PartitionMode::Partitioned, true) = (hashed(j.left()), hashed(j.right()).filter(|&k| !own(k)), *j.partition_mode(), allowed(j)) {
                out.push(Join { build, probe });
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    out
}

/// How a filter made of a join's build keys (their least and greatest value, and the keys as a list) fits its probe side:
/// whether it keeps every row the join matches (`fit`).
pub(crate) enum Fit {
    /// It does.
    Whole,
    /// It does once widened (`widened`) by this test: whether a row's float key is a zero.
    Widened(Arc<dyn PhysicalExpr>),
    /// It doesn't.
    None,
}

/// How a filter made of join `j`'s build keys fits, by how each key's type compares and how the join matches it. The join
/// takes 0.0 and -0.0 for one value, and the list doesn't, nor do the bounds, whose order puts -0.0 first: a filter of
/// floats is widened. A struct or a list with a NULL inside comes first in a comparison, and is left out of the least and
/// greatest; an interval is compared field by field: such a join makes no filter. DataFusion's own
/// (`same_names::Unmixed`) and the shuffled one (`allowed`) dropped rows by chance, by which side was in first (12-22).
pub(crate) fn fit(j: &HashJoinExec) -> Fit {
    fn plain(t: &DataType) -> bool {
        match t {
            DataType::Dictionary(_, v) => plain(v),
            t => !(t.is_floating() || t.is_nested() || matches!(t, DataType::Interval(_))),
        }
    }
    let (schema, probe) = (j.right().schema(), j.on().iter().map(|(_, k)| k.clone()).collect::<Vec<_>>());
    match probe.iter().all(|k| k.data_type(&schema).is_ok_and(|t| t.is_floating() || plain(&t))) {
        true => zero(&probe, &schema).map_or(Fit::Whole, Fit::Widened),
        false => Fit::None,
    }
}

/// Whether a float among the key expressions `keys` is a zero, of either sign, as a scan can prune by it; None where none
/// of them is a float.
fn zero(keys: &[Arc<dyn PhysicalExpr>], schema: &Schema) -> Option<Arc<dyn PhysicalExpr>> {
    let of = |k: &Arc<dyn PhysicalExpr>| {
        let zero = k.data_type(schema).ok().filter(DataType::is_floating).and_then(|t| ScalarValue::new_zero(&t).ok())?;
        let least = Arc::new(BinaryExpr::new(k.clone(), Operator::GtEq, lit(zero.arithmetic_negate().ok()?)));
        Some(Arc::new(BinaryExpr::new(least, Operator::And, Arc::new(BinaryExpr::new(k.clone(), Operator::LtEq, lit(zero))))) as Arc<dyn PhysicalExpr>)
    };
    keys.iter().filter_map(of).reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::Or, b)))
}

/// `filter`, made of build keys, letting through every row the join may match by its float keys: one whose key is a zero
/// (`zero`) too, and every row where the build side holds a NaN, the least or greatest of its keys then: a Parquet
/// footer's greatest value leaves NaN out, so a scan would skip a row group of the very rows that match.
fn widened(filter: Arc<dyn PhysicalExpr>, zero: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
    let literal = |e: &Arc<dyn PhysicalExpr>, is: &dyn Fn(&ScalarValue) -> bool| e.downcast_ref::<Literal>().is_some_and(|l| is(l.value()));
    let nan = |v: &ScalarValue| matches!(v, ScalarValue::Float64(Some(x)) if x.is_nan()) || matches!(v, ScalarValue::Float32(Some(x)) if x.is_nan()) || matches!(v, ScalarValue::Float16(Some(x)) if x.is_nan());
    if literal(&filter, &|_| true) {
        return filter; // (true: the build side isn't in yet. False: it is, and holds no key)
    }
    match crate::optimize::any_value(&filter, &mut |e| literal(e, &nan)) {
        true => lit(true),
        false => Arc::new(BinaryExpr::new(filter, Operator::Or, zero)),
    }
}

/// A join's own filter, which changes as its build side comes in, `widened` as it is each time it is read.
#[derive(Debug, Clone)]
pub(crate) struct Widened {
    pub filter: Arc<dyn PhysicalExpr>,
    pub zero: Arc<dyn PhysicalExpr>,
}

impl PartialEq for Widened {
    fn eq(&self, o: &Widened) -> bool { self.filter.eq(&o.filter) && self.zero.eq(&o.zero) }
}

impl Eq for Widened {}

impl std::hash::Hash for Widened {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.filter.hash(h);
        self.zero.hash(h);
    }
}

impl std::fmt::Display for Widened {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "{} OR {}", self.filter, self.zero) }
}

impl PhysicalExpr for Widened {
    fn data_type(&self, _: &Schema) -> datafusion::error::Result<DataType> { Ok(DataType::Boolean) }
    fn nullable(&self, _: &Schema) -> datafusion::error::Result<bool> { Ok(true) }
    fn evaluate(&self, batch: &datafusion::arrow::array::RecordBatch) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        widened(snapshot_physical_expr(self.filter.clone())?, self.zero.clone()).evaluate(batch)
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { vec![&self.filter, &self.zero] }
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> datafusion::error::Result<Arc<dyn PhysicalExpr>> {
        let [filter, zero]: [Arc<dyn PhysicalExpr>; 2] = children.try_into().map_err(|c: Vec<_>| datafusion::error::DataFusionError::Internal(format!("Widened has two children, not {}", c.len())))?;
        Ok(Arc::new(Widened { filter, zero }))
    }
    // (what a scan prunes by: the filter as it is now, its own snapshot taken first)
    fn snapshot(&self) -> datafusion::error::Result<Option<Arc<dyn PhysicalExpr>>> { Ok(Some(widened(snapshot_physical_expr(self.filter.clone())?, self.zero.clone()))) }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self}") }
}

/// Whether join `j` may filter its probe side by its build keys: DataFusion's own rule for its dynamic filter (the ON
/// clause's: a predicate on the probe side may go below it; a null-aware join with a nullable build key never), and
/// only where a null key matches nothing (the filter drops nulls) and it fits the keys (`fit`).
pub(crate) fn allowed(j: &HashJoinExec) -> bool {
    let nullable = j.on().iter().any(|(build, _)| build.nullable(&j.left().schema()).unwrap_or(true));
    j.join_type().on_lr_is_preserved().1 && !(j.null_aware && nullable) && j.null_equality() == NullEquality::NullEqualsNothing && !matches!(fit(j), Fit::None)
}

/// Waits until `filter` is complete. It listens from before it looks: DataFusion's own wait (`wait_complete`) looks and then listens, and
/// a filter completed between the two tells nobody, so that wait has no end.
pub(crate) async fn complete(filter: &Arc<DynamicFilterPhysicalExpr>) {
    let _listens = DynamicFilterTracking::classify(&(filter.clone() as Arc<dyn PhysicalExpr>));
    filter.wait_complete().await;
}

/// The top of a probe side's step: it offers its join's merged filter to the scans below it, in DataFusion's Post phase
/// of filter pushdown, as a join offers its own (`offered`), and keeps back the rows that pass none of it itself, so
/// what a scan couldn't prune (a row group whose keys span the build's) is still not shuffled.
///
/// With `wait`, it reads nothing until its filter is complete (or `wait` has passed): a build side expected small
/// against its probe (`waits`) is in before long, and filtered, the probe sends a few of its rows, not all of them.
/// TPC-H q22 at SF10 on 3 nodes, 12-03: 63 K customers built, and all 15 M orders shuffled to probe them.
#[derive(Debug)]
pub(crate) struct OfferExec {
    input: Arc<dyn ExecutionPlan>,
    filter: Arc<DynamicFilterPhysicalExpr>,
    wait: Option<std::time::Duration>,
}

/// `top` with `filter` offered to its scans (pushed down once, by DataFusion's own rule, under `config`), read once
/// it is complete when `wait` is given (at most that long).
pub(crate) fn offered(top: Arc<dyn ExecutionPlan>, filter: Arc<DynamicFilterPhysicalExpr>, wait: Option<std::time::Duration>, config: &datafusion::common::config::ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    let offer: Arc<dyn ExecutionPlan> = Arc::new(OfferExec { input: top, filter, wait });
    pushed(offer, config)
}

/// A step's plan with its joins' filters pushed down to its scans, once its rules have run: by DataFusion's own rule, as
/// one node's rules push its joins' (`optimize::physical_rules`), and what they do to the filters that came down.
pub(crate) fn pushed(top: Arc<dyn ExecutionPlan>, config: &datafusion::common::config::ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    Ok(crate::nans::NanBounds.optimize(crate::same_names::Unmixed::post().optimize(top, config)?, config)?)
}

impl DisplayAs for OfferExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "OfferExec: filter={}{}", self.filter, if self.wait.is_some() { ", waits for it" } else { "" })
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
        Ok(Arc::new(OfferExec { input: children[0].clone(), filter: self.filter.clone(), wait: self.wait }))
    }
    fn execute(&self, partition: usize, ctx: Arc<datafusion::execution::TaskContext>) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        let (input, filter, wait, schema) = (self.input.clone(), self.filter.clone(), self.wait, self.input.schema());
        // (its scans opened after the wait: they prune by the filter as it is then)
        let rows = futures::TryStreamExt::try_flatten(futures::stream::once(async move {
            if let Some(wait) = wait {
                let _ = tokio::time::timeout(wait, complete(&filter)).await;
            }
            input.execute(partition, ctx)
        }));
        let filter = self.filter.clone();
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
/// `crate::bounds`' encoding (base64), as the catalog's file bounds are; or, where there are too many to list, their
/// Bloom filter's bits (base64 of its words, little-endian), and how many keys they hold (`count`), so that a merge of
/// them is sized for all of them.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Sent {
    pub bounds: Vec<Option<(String, String)>>,
    #[serde(default)]
    pub list: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bloom: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub count: usize,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

fn put(v: &ScalarValue) -> Option<String> {
    crate::bounds::encode(v).map(|b| base64::engine::general_purpose::STANDARD.encode(b))
}

fn got(s: &str, t: &DataType) -> Option<ScalarValue> {
    crate::bounds::decode(&base64::engine::general_purpose::STANDARD.decode(s).ok()?, t)
}

/// What a build side hashed, by key column: the least and greatest value (nulls never match a key, so they don't
/// count), the keys themselves while they come to at most `cap` bytes, for a one-column key only (an in-list takes
/// one expression), and a Bloom filter of the keys, of any columns (`Bloom`; none once too full to drop much).
pub(crate) struct Keys {
    bounds: Vec<(MinAccumulator, MaxAccumulator)>,
    list: Option<Vec<ArrayRef>>,
    bytes: usize,
    cap: usize,
    bloom: Option<Bloom>,
    count: usize,
    members: usize,
}

impl Keys {
    /// None hashed yet, of key columns of `types`, listing keys up to `cap` bytes. Its Bloom filter is sized, when sent,
    /// for its keys on each of `members` members (`with_members`; one by default).
    pub(crate) fn new(types: &[datafusion::arrow::datatypes::DataType], cap: usize) -> Result<Keys> {
        let bounds = types.iter().map(|t| Ok((MinAccumulator::try_new(t)?, MaxAccumulator::try_new(t)?))).collect::<Result<_>>()?;
        Ok(Keys { bounds, list: (types.len() == 1 && cap > 0).then(Vec::new), bytes: 0, cap, bloom: Some(Bloom::new(Bloom::MOST)), count: 0, members: 1 })
    }

    /// As it is, its Bloom filter sized for `members` members' keys, each about as many as its own.
    pub(crate) fn with_members(mut self, members: usize) -> Keys {
        self.members = members.max(1);
        self
    }

    /// The key columns of a batch it hashed.
    pub(crate) fn add(&mut self, columns: &[ArrayRef]) -> Result<()> {
        for ((min, max), c) in self.bounds.iter_mut().zip(columns) {
            min.update_batch(std::slice::from_ref(c))?;
            max.update_batch(std::slice::from_ref(c))?;
        }
        if let Some(bloom) = self.bloom.as_mut() {
            self.count += bloom.insert(columns)?;
            if self.count > Bloom::MOST / Bloom::BITS_A_KEY * 4 {
                self.bloom = None; // (a quarter of the bits a key at its most: too full to drop much, and not hashed on)
            }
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

    /// Another member's, for the same join: the bounds of both, both lists while together they stay under the cap, and
    /// both Bloom filters, one made of a list's keys where a member listed them all and sent none, or of both lists' keys
    /// where each was under the cap and together they are past it.
    pub(crate) fn merge(&mut self, other: Keys) -> Result<()> {
        for ((min, max), (mut omin, mut omax)) in self.bounds.iter_mut().zip(other.bounds) {
            min.merge_batch(&[omin.evaluate()?.to_array()?])?;
            max.merge_batch(&[omax.evaluate()?.to_array()?])?;
        }
        self.count += other.count;
        self.bloom = match (self.bloom.take(), other.bloom) {
            (Some(mut a), Some(b)) => {
                a.or(b);
                Some(a)
            }
            (Some(mut a), None) => other.list.as_ref().map(|list| list.iter().try_for_each(|k| a.insert(std::slice::from_ref(k)).map(|_| ()))).transpose()?.map(|_| a),
            (None, Some(mut b)) => self.list.as_ref().map(|list| list.iter().try_for_each(|k| b.insert(std::slice::from_ref(k)).map(|_| ()))).transpose()?.map(|_| b),
            (None, None) => None,
        };
        self.bytes += other.bytes;
        self.list = match (self.list.take(), other.list) {
            (Some(mut list), Some(more)) if self.bytes <= self.cap => {
                list.extend(more);
                Some(list)
            }
            (Some(list), Some(more)) if self.bloom.is_none() => {
                let mut bloom = Bloom::new(Bloom::MOST); // (folded to its keys' size when sent, `sent`)
                list.iter().chain(&more).try_for_each(|k| bloom.insert(std::slice::from_ref(k)).map(|_| ()))?;
                self.bloom = Some(bloom);
                None
            }
            _ => None,
        };
        Ok(())
    }

    /// The filter for the probe side's key expressions `probe` (in the build side's key order), over `schema`: each
    /// key between its least and greatest value, and in the list when there is one of at most `distinct` keys (the
    /// shapes DataFusion's pruning knows: not BETWEEN, not a struct IN; its own cap on an in-list's keys), or else in
    /// the Bloom filter while it is half empty or more (one made of the list when only it came). False when no key was
    /// hashed on any member: no probe row can match. `widened` where a key is a float.
    pub(crate) fn filter(&mut self, probe: &[Arc<dyn PhysicalExpr>], schema: &Schema, distinct: usize) -> Result<Arc<dyn PhysicalExpr>> {
        let filter = self.of_values(probe, schema, distinct)?;
        Ok(match zero(probe, schema) {
            Some(zero) => widened(filter, zero),
            None => filter,
        })
    }

    /// `filter`, by the keys' values alone.
    fn of_values(&mut self, probe: &[Arc<dyn PhysicalExpr>], schema: &Schema, distinct: usize) -> Result<Arc<dyn PhysicalExpr>> {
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
                return Ok(parts.into_iter().reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::And, b)) as Arc<dyn PhysicalExpr>).unwrap_or_else(|| lit(true)));
            }
        }
        let bloom = match (&self.bloom, &self.list) {
            (Some(b), _) => Some(b.clone()),
            (None, Some(list)) => {
                let mut b = Bloom::new(Bloom::sized(list.iter().map(|a| a.len()).sum::<usize>()));
                list.iter().try_for_each(|k| b.insert(std::slice::from_ref(k)).map(|_| ()))?;
                Some(b)
            }
            (None, None) => None,
        };
        if let Some(b) = bloom.filter(|b| b.useful()) {
            parts.push(Arc::new(BloomExpr { keys: probe.to_vec(), bloom: Arc::new(b), tally: Arc::default() }));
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
        // (its Bloom filter only where its keys aren't all listed: a list makes one again, `merge`, `filter`)
        let bloom = match (&list, self.bloom.as_mut()) {
            (None, Some(b)) => {
                b.fold(Bloom::sized(self.count * self.members));
                b.useful().then(|| b.sent())
            }
            _ => None,
        };
        Ok(Some(Sent { bounds, list, bloom, count: self.count }))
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
        keys.bloom = sent.bloom.as_deref().and_then(Bloom::got);
        keys.count = sent.count.max(keys.list.as_ref().map_or(0, |list| list.iter().map(|a| a.len()).sum()));
        Ok(Some(keys))
    }

    /// The least and greatest value of each key column, as scalars.
    #[cfg(test)]
    fn bounds(&mut self) -> Result<Vec<(ScalarValue, ScalarValue)>> {
        self.bounds.iter_mut().map(|(min, max)| Ok((min.evaluate()?, max.evaluate()?))).collect()
    }
}

/// A Bloom filter of a build side's keys: `HASHES` bits a key in a power of two of bits, each bit's place the low bits of
/// the key's hash plus a multiple of its high ones (DataFusion's fixed-seed `create_hashes`: the same on every member and
/// for the probe side's rows, whatever the key's columns). Folded in half it is the filter of half the bits (a place is
/// a sum's low bits, and half of them are the low bits of half), so members' filters of different sizes merge (`or`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Bloom {
    words: Vec<u64>,
}

impl Bloom {
    /// Its bits a key, where it is sized for them (`sized`): one in about 200 keys not hashed passes.
    const BITS_A_KEY: usize = 16;
    /// The most bits one has (1 MiB): 2 M keys and more fill half of it.
    const MOST: usize = 1 << 23;
    const LEAST: usize = 1 << 12;
    const HASHES: u64 = 3;

    fn new(bits: usize) -> Bloom {
        Bloom { words: vec![0; bits / 64] }
    }

    /// The bits a filter of `keys` keys has: a power of two between `LEAST` and `MOST`.
    fn sized(keys: usize) -> usize {
        keys.saturating_mul(Self::BITS_A_KEY).next_power_of_two().clamp(Self::LEAST, Self::MOST)
    }

    fn bits(&self) -> u64 {
        self.words.len() as u64 * 64
    }

    fn state() -> datafusion::common::hash_utils::RandomState {
        datafusion::common::hash_utils::RandomState::with_seed(0x706f_6e64_7261) // ("pondra")
    }

    /// Each row's hash of `columns`, and whether it has a key (no column null: a null matches nothing).
    fn hashes(columns: &[ArrayRef]) -> Result<(Vec<u64>, Option<datafusion::arrow::buffer::NullBuffer>)> {
        let rows = columns.first().map_or(0, |c| c.len());
        let mut hashes = vec![0; rows];
        datafusion::common::hash_utils::create_hashes(columns, &Self::state(), &mut hashes)?;
        let nulls = columns.iter().fold(None, |all: Option<datafusion::arrow::buffer::NullBuffer>, c| datafusion::arrow::buffer::NullBuffer::union(all.as_ref(), c.logical_nulls().as_ref()));
        Ok((hashes, nulls))
    }

    /// Hash `h`'s `i`th bit's place in `bits` bits.
    fn place(h: u64, i: u64, bits: u64) -> usize {
        (h.wrapping_add(i.wrapping_mul((h >> 32) | 1)) & (bits - 1)) as usize
    }

    /// The keys of `columns` (a row with a null in any of them is none), how many it took.
    fn insert(&mut self, columns: &[ArrayRef]) -> Result<usize> {
        let (hashes, nulls) = Self::hashes(columns)?;
        let mut took = 0;
        for (i, h) in hashes.into_iter().enumerate() {
            if nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
                let bits = self.bits();
                for k in 0..Self::HASHES {
                    let at = Self::place(h, k, bits);
                    self.words[at / 64] |= 1 << (at % 64);
                }
                took += 1;
            }
        }
        Ok(took)
    }

    fn holds(&self, h: u64) -> bool {
        let bits = self.bits();
        (0..Self::HASHES).all(|k| {
            let at = Self::place(h, k, bits);
            self.words[at / 64] & (1 << (at % 64)) != 0
        })
    }

    /// Folded to `bits` bits, where it has more.
    fn fold(&mut self, bits: usize) {
        while self.words.len() > (bits / 64).max(1) {
            let half = self.words.len() / 2;
            let (low, high) = self.words.split_at_mut(half);
            low.iter_mut().zip(high.iter()).for_each(|(l, h)| *l |= h);
            self.words.truncate(half);
        }
    }

    /// Both its keys and `other`'s, in the smaller's bits.
    fn or(&mut self, mut other: Bloom) {
        let bits = self.words.len().min(other.words.len()) * 64;
        self.fold(bits);
        other.fold(bits);
        self.words.iter_mut().zip(other.words).for_each(|(a, b)| *a |= b);
    }

    /// Whether it drops enough to be worth a probe row's hash: half of its bits or fewer set (one row in eight not
    /// hashed then passes, at most).
    fn useful(&self) -> bool {
        self.words.iter().map(|w| w.count_ones() as u64).sum::<u64>() * 2 <= self.bits()
    }

    fn sent(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.words.iter().flat_map(|w| w.to_le_bytes()).collect::<Vec<u8>>())
    }

    /// What `sent` made, where it reads as one.
    fn got(s: &str) -> Option<Bloom> {
        let bytes = base64::engine::general_purpose::STANDARD.decode(s).ok()?;
        let words: Vec<u64> = bytes.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().expect("8 bytes"))).collect();
        (bytes.len() % 8 == 0 && words.len().is_power_of_two()).then_some(Bloom { words })
    }
}

/// A probe row's keys (`keys`, in the build side's key order) in a build side's Bloom filter: false where they aren't,
/// or where one is null. One that has checked `Tally::LOOKED` rows and let nearly all through (`Tally::useless`) stops
/// checking for `Tally::SKIPPED` rows: they pass, as with no filter, and the probe no longer pays its hashes for nothing.
/// Then it looks again, as a probe's rows may differ further on (a table sorted by its key). TPC-DS at SF10 on 3 nodes
/// (12-04): q64 and q29's filters sent no fewer bytes, and q64, whose sides each send 74 MB, took 8% longer.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct BloomExpr {
    keys: Vec<Arc<dyn PhysicalExpr>>,
    bloom: Arc<Bloom>,
    tally: Arc<Tally>, // (the probe step's partitions', on this node: they share the expression)
}

/// The rows a Bloom filter has checked and let through since it last looked afresh, and those it let through unchecked
/// since (`BloomExpr`). Its partitions count into it at once, so the counts are close, not exact: enough to decide by.
/// Every tally is equal to any other: what a filter is doesn't depend on what it has seen.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    checked: std::sync::atomic::AtomicU64,
    passed: std::sync::atomic::AtomicU64,
    skipped: std::sync::atomic::AtomicU64,
}

impl Tally {
    /// The rows a filter checks before it may stop.
    const LOOKED: u64 = 1 << 16;
    /// The rows it then lets through unchecked before it looks again: it checks about one row in seventeen while it
    /// drops almost nothing.
    const SKIPPED: u64 = 1 << 20;

    /// Whether it has checked enough rows and let 90% or more of them through: what it drops then saves less than its
    /// hashes cost.
    fn useless(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let checked = self.checked.load(Relaxed);
        checked >= Tally::LOOKED && self.passed.load(Relaxed).saturating_mul(10) >= checked.saturating_mul(9)
    }

    /// Whether `rows` rows pass unchecked: while it is useless, until `SKIPPED` rows have, when it starts to look afresh.
    fn skips(&self, rows: usize) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.useless() {
            return false;
        }
        if self.skipped.fetch_add(rows as u64, Relaxed) < Tally::SKIPPED {
            return true;
        }
        self.checked.store(0, Relaxed);
        self.passed.store(0, Relaxed);
        self.skipped.store(0, Relaxed);
        false
    }

    fn saw(&self, rows: usize, passed: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        self.checked.fetch_add(rows as u64, Relaxed);
        self.passed.fetch_add(passed as u64, Relaxed);
    }
}

impl PartialEq for Tally {
    fn eq(&self, _: &Tally) -> bool {
        true
    }
}

impl Eq for Tally {}

impl std::hash::Hash for Tally {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}

impl std::fmt::Display for BloomExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let keys: Vec<String> = self.keys.iter().map(|k| k.to_string()).collect();
        write!(f, "bloom({}, {} KB)", keys.join(", "), self.bloom.bits() / 8 / 1024)
    }
}

impl PhysicalExpr for BloomExpr {
    fn data_type(&self, _: &Schema) -> datafusion::error::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _: &Schema) -> datafusion::error::Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &datafusion::arrow::array::RecordBatch) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        let rows = batch.num_rows();
        if self.tally.skips(rows) {
            return Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(datafusion::arrow::array::BooleanArray::new(datafusion::arrow::buffer::BooleanBuffer::new_set(rows), None))));
        }
        let columns = self.keys.iter().map(|k| k.evaluate(batch)?.into_array(rows)).collect::<datafusion::error::Result<Vec<_>>>()?;
        let (hashes, nulls) = Bloom::hashes(&columns).map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
        let kept = datafusion::arrow::buffer::BooleanBuffer::collect_bool(rows, |i| nulls.as_ref().is_none_or(|n| n.is_valid(i)) && self.bloom.holds(hashes[i]));
        self.tally.saw(rows, kept.count_set_bits());
        Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(datafusion::arrow::array::BooleanArray::new(kept, None))))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.keys.iter().collect()
    }

    fn with_new_children(self: Arc<Self>, keys: Vec<Arc<dyn PhysicalExpr>>) -> datafusion::error::Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(BloomExpr { keys, bloom: self.bloom.clone(), tally: self.tally.clone() }))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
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

    /// A filter completed at the very moment another thread begins to wait for it is heard of (`complete`).
    #[tokio::test]
    async fn a_filter_completed_as_it_is_waited_for_is_heard_of() {
        const TIMES: usize = 20_000;
        let filters: Arc<Vec<Arc<DynamicFilterPhysicalExpr>>> = Arc::new((0..TIMES).map(|_| Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(true)))).collect());
        let at = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (theirs, now) = (filters.clone(), at.clone());
        let marks = std::thread::spawn(move || {
            for (i, f) in theirs.iter().enumerate() {
                while now.load(std::sync::atomic::Ordering::Acquire) <= i {
                    std::hint::spin_loop();
                }
                f.mark_complete();
            }
        });
        let mut missed = 0;
        for (i, f) in filters.iter().enumerate() {
            at.store(i + 1, std::sync::atomic::Ordering::Release);
            missed += usize::from(tokio::time::timeout(std::time::Duration::from_secs(1), complete(f)).await.is_err());
        }
        marks.join().unwrap();
        assert_eq!(missed, 0, "of {TIMES}");
    }

    /// A Bloom filter that lets nearly every probe row through stops checking once it has seen `Tally::LOOKED` rows:
    /// the next `Tally::SKIPPED` rows pass, as with no filter, and then it looks again. One that drops most rows keeps
    /// dropping them.
    #[test]
    fn a_bloom_filter_that_drops_almost_nothing_checks_only_now_and_then() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let filter = |keys: std::ops::Range<i64>| -> Arc<dyn PhysicalExpr> {
            let mut bloom = Bloom::new(Bloom::sized(keys.clone().count()));
            bloom.insert(&[Arc::new(Int64Array::from_iter_values(keys)) as ArrayRef]).unwrap();
            Arc::new(BloomExpr { keys: vec![col("k", &schema).unwrap()], bloom: Arc::new(bloom), tally: Arc::default() })
        };
        let rows = (Tally::LOOKED + 1000) as i64;
        let every: Vec<i64> = (0..rows).collect();
        // Every probe key among the build's: once it has seen enough of them, a key the build hasn't passes too.
        let matches_all = filter(0..rows);
        assert!(passes(&matches_all, &[rows + 7]) == [false], "before: a key not built is dropped");
        assert!(passes(&matches_all, &every).iter().all(|&p| p));
        assert_eq!(passes(&matches_all, &[rows + 7]), [true], "after: it no longer checks");
        // Until it has let `SKIPPED` rows through unchecked: then it looks again, and drops what it should.
        let unbuilt: Vec<i64> = (rows..rows + Tally::SKIPPED as i64).collect();
        assert!(passes(&matches_all, &unbuilt).iter().all(|&p| p), "unchecked, every row passes");
        assert_eq!(passes(&matches_all, &[rows + 7]), [false], "it looks again");
        // A tenth of them: it keeps dropping the rest.
        let matches_few = filter(0..rows / 10);
        assert!(passes(&matches_few, &every).iter().filter(|&&p| p).count() < every.len() / 5);
        assert_eq!(passes(&matches_few, &[rows + 7]), [false], "a filter that drops most rows goes on dropping them");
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
        // More distinct keys than an in-list may hold: the bounds and the keys' Bloom filter.
        let mut many = Keys::new(&[DataType::Int64], 1 << 20).unwrap();
        many.add(&[ints(&[Some(5), Some(9), Some(7)])]).unwrap();
        assert_eq!(passes(&many.filter(&key, &schema, 2).unwrap(), &[6, 7]), [false, true]);
        // Over the cap, the bounds and the Bloom filter: 6 is dropped. (A row the filter lets through and that matches
        // nothing stays correct: the join drops it.)
        let (mut one, mut two) = (Keys::new(&[DataType::Int64], 1).unwrap(), Keys::new(&[DataType::Int64], 1).unwrap());
        one.add(&[ints(&[Some(5), Some(9)])]).unwrap();
        two.add(&[ints(&[Some(7)])]).unwrap();
        one.merge(two).unwrap();
        let filter = one.filter(&key, &schema, 150).unwrap();
        assert_eq!(passes(&filter, &[4, 5, 6, 7, 9, 10]), [false, true, false, true, true, false]);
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

    /// A filter of float keys lets both zeros through and drops the rest as any filter does; one of a build side with a NaN
    /// drops nothing, for a scan's footers say nothing of NaN. The join's own, which changes as it is read, does the same.
    #[test]
    fn a_filter_of_floats_keeps_both_zeros_and_every_row_beside_a_nan() {
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Float64, true)]));
        let key = [col("d", &schema).unwrap()];
        let floats = |v: &[f64]| Arc::new(datafusion::arrow::array::Float64Array::from(v.to_vec())) as ArrayRef;
        let rows = RecordBatch::try_new(schema.clone(), vec![floats(&[-0.0, 0.0, 5.0, 6.0, 8.0, 9.0, f64::NAN])]).unwrap();
        let kept = |f: &Arc<dyn PhysicalExpr>| -> Vec<bool> { f.evaluate(&rows).unwrap().into_array(7).unwrap().as_any().downcast_ref::<BooleanArray>().unwrap().iter().map(|b| b == Some(true)).collect() };
        for cap in [1 << 20, 1] {
            // (listed, and over the cap)
            for (built, want) in [
                (vec![5.0, 8.0], [true, true, true, false, true, false, false]),
                (vec![0.0, 8.0], [true, true, false, false, true, false, false]),
                (vec![-0.0], [true, true, false, false, false, false, false]),
                (vec![5.0, f64::NAN], [true; 7]),
                (vec![5.0, -f64::NAN], [true; 7]),
            ] {
                let mut keys = Keys::new(&[DataType::Float64], cap).unwrap();
                keys.add(&[floats(&built)]).unwrap();
                assert_eq!(kept(&keys.filter(&key, &schema, 150).unwrap()), want, "{built:?}, cap {cap}");
                let own = Arc::new(DynamicFilterPhysicalExpr::new(key.to_vec(), lit(true)));
                let read = Arc::new(Widened { filter: own.clone(), zero: zero(&key, &schema).unwrap() }) as Arc<dyn PhysicalExpr>;
                assert_eq!(kept(&read), [true; 7], "the build side isn't in yet");
                own.update(keys.of_values(&key, &schema, 150).unwrap()).unwrap();
                assert_eq!(kept(&read), want, "{built:?}, as the join reads it");
                assert_eq!(kept(&snapshot_physical_expr(read).unwrap()), want, "{built:?}, as a scan prunes by it");
            }
        }
        let mut none = Keys::new(&[DataType::Float64], 1 << 20).unwrap();
        assert_eq!(kept(&none.filter(&key, &schema, 150).unwrap()), [false; 7], "nothing built, nothing matches");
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
    fn a_key_of_two_columns_is_filtered_by_each_column_s_bounds_and_the_pairs_bloom_filter_not_listed() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Utf8, true)]);
        let mut keys = Keys::new(&[DataType::Int64, DataType::Utf8], 1 << 20).unwrap();
        keys.add(&[ints(&[Some(3), Some(1)]), Arc::new(StringArray::from(vec!["m", "c"]))]).unwrap();
        assert!(keys.list.is_none(), "an in-list takes one expression");
        assert_eq!(keys.bounds().unwrap(), vec![(ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(3))), (ScalarValue::from("c"), ScalarValue::from("m"))]);
        let filter = keys.filter(&[col("a", &schema).unwrap(), col("b", &schema).unwrap()], &schema, 150).unwrap();
        // (2, d) is in both columns' bounds but no pair built; (3, c) mixes two pairs' columns; (1, c) was built.
        let batch = RecordBatch::try_new(Arc::new(schema), vec![ints(&[Some(2), Some(2), Some(4), Some(3), Some(1)]), Arc::new(StringArray::from(vec!["d", "z", "d", "c", "c"]))]).unwrap();
        let out = filter.evaluate(&batch).unwrap().into_array(5).unwrap();
        assert_eq!(out.as_any().downcast_ref::<BooleanArray>().unwrap(), &BooleanArray::from(vec![false, false, false, false, true]));
    }

    #[test]
    fn many_keys_go_as_a_bloom_filter_that_drops_almost_every_probe_row_matching_none() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let key = [col("k", &schema).unwrap()];
        // Two members' build sides of 50 K even keys each: past an in-list's 128 KB (DataFusion's cap, which spmd gives),
        // so their Bloom filters go.
        let cap = datafusion::common::config::ConfigOptions::new().optimizer.hash_join_inlist_pushdown_max_size;
        let built = |m: i64| {
            let mut keys = Keys::new(&[DataType::Int64], cap).unwrap().with_members(2);
            keys.add(&[ints(&(0..50_000).map(|i| Some((m * 50_000 + i) * 2)).collect::<Vec<_>>())]).unwrap();
            keys
        };
        let (mut one, mut two) = (built(0), built(1));
        // The second's goes over the wire, folded to the bits its keys over both members need, and is merged into the
        // first's, which is still whole (1 MiB): the merge folds that one to the smaller size, so both keys' bits meet.
        let sent = two.sent().unwrap().unwrap();
        assert!(sent.list.is_none() && sent.bloom.as_ref().is_some_and(|b| b.len() < 400_000), "a Bloom filter of 2 M bits, not a list");
        let sent: Sent = serde_json::from_str(&serde_json::to_string(&sent).unwrap()).unwrap();
        one.merge(Keys::from_sent(&sent, &[DataType::Int64], cap).unwrap().unwrap()).unwrap();
        // (a filter for each probe below: one that saw 100 K keys pass would stop checking for a while, `Tally`)
        let mut filter = || one.filter(&key, &schema, 150).unwrap();
        let evens: Vec<i64> = (0..100_000).map(|i| i * 2).collect();
        assert!(passes(&filter(), &evens).into_iter().all(|p| p), "every key built passes");
        let odds: Vec<i64> = (0..100_000).map(|i| i * 2 + 1).collect();
        let before = passes(&filter(), &odds);
        let passed = before.iter().filter(|p| **p).count();
        assert!(passed < 1_000, "{passed} of 100 K rows matching no key passed, where about 270 should");
        assert_eq!(passes(&filter(), &[-2, 200_000]), [false, false], "out of the bounds");
        // A merged filter goes on too: what a coordinator tells the members probing.
        let told: Sent = serde_json::from_str(&serde_json::to_string(&one.sent().unwrap().unwrap()).unwrap()).unwrap();
        let mut back = Keys::from_sent(&told, &[DataType::Int64], cap).unwrap().unwrap();
        let mut again = || back.filter(&key, &schema, 150).unwrap();
        assert_eq!(passes(&again(), &odds), before, "the same rows pass after the wire");
        assert!(passes(&again(), &evens).into_iter().all(|p| p));
    }

    #[test]
    fn members_that_each_listed_their_keys_but_together_are_past_the_cap_send_a_bloom_filter() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let key = [col("k", &schema).unwrap()];
        // Three members' build sides of 7,000 even keys each: each lists its own (56 KB, under the 128 KB cap), and
        // together they are past it, as TPC-H q22's customers over three nodes are. The coordinator merges what the wire
        // carried, as `spmd::merged_keys` does, and tells the members its merge.
        let cap = datafusion::common::config::ConfigOptions::new().optimizer.hash_join_inlist_pushdown_max_size;
        let mut merged: Option<Keys> = None;
        for m in 0..3i64 {
            let mut keys = Keys::new(&[DataType::Int64], cap).unwrap().with_members(3);
            keys.add(&[ints(&(0..7_000).map(|i| Some((m * 7_000 + i) * 2)).collect::<Vec<_>>())]).unwrap();
            let sent = keys.sent().unwrap().unwrap();
            assert!(sent.list.is_some() && sent.bloom.is_none(), "each member lists its keys");
            let sent: Sent = serde_json::from_str(&serde_json::to_string(&sent).unwrap()).unwrap();
            let one = Keys::from_sent(&sent, &[DataType::Int64], cap).unwrap().unwrap();
            match merged.as_mut() {
                Some(all) => all.merge(one).unwrap(),
                None => merged = Some(one),
            }
        }
        let told = merged.unwrap().sent().unwrap().unwrap();
        assert!(told.list.is_none() && told.bloom.is_some(), "too many to list together: a Bloom filter goes");
        let told: Sent = serde_json::from_str(&serde_json::to_string(&told).unwrap()).unwrap();
        let filter = Keys::from_sent(&told, &[DataType::Int64], cap).unwrap().unwrap().filter(&key, &schema, 150).unwrap();
        let evens: Vec<i64> = (0..21_000).map(|i| i * 2).collect();
        assert!(passes(&filter, &evens).into_iter().all(|p| p), "every key built passes");
        let odds: Vec<i64> = (0..21_000).map(|i| i * 2 + 1).collect();
        let passed = passes(&filter, &odds).into_iter().filter(|p| *p).count();
        assert!(passed < 400, "{passed} of 21 K rows matching no key passed");
    }
}
