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

//! Statistics computation for physical plans.
//!
//! [`StatisticsArgs`] provides external context to
//! [`ExecutionPlan::statistics_from_inputs`].

use crate::ExecutionPlan;
use datafusion_common::{
    HashMap, Result, Statistics, assert_eq_or_internal_err, assert_or_internal_err,
};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

/// Per-call memoization cache for statistics computation.
///
/// Keyed by `(plan node pointer address, partition)`. Shared across
/// a single statistics walk via [`StatisticsContext`].
///
/// The pointer-based key is safe within a single synchronous walk:
/// all `Arc<dyn ExecutionPlan>` nodes are held by the plan tree for
/// the duration of the walk, so addresses cannot be reused.
#[derive(Debug, Default)]
struct StatsCache(HashMap<(usize, Option<usize>), Arc<Statistics>>);

impl StatsCache {
    fn get(
        &self,
        plan: &dyn ExecutionPlan,
        partition: Option<usize>,
    ) -> Option<&Arc<Statistics>> {
        let key = (
            plan as *const dyn ExecutionPlan as *const () as usize,
            partition,
        );
        self.0.get(&key)
    }

    fn insert(
        &mut self,
        plan: &dyn ExecutionPlan,
        partition: Option<usize>,
        stats: Arc<Statistics>,
    ) {
        let key = (
            plan as *const dyn ExecutionPlan as *const () as usize,
            partition,
        );
        self.0.insert(key, stats);
    }
}

/// Arguments passed to [`ExecutionPlan::statistics_from_inputs`] carrying
/// external information that operators can use when computing their
/// statistics.
#[derive(Debug, Default, Clone)]
pub struct StatisticsArgs {
    partition: Option<usize>,
}

impl StatisticsArgs {
    /// Creates new statistics arguments.
    ///
    /// By default the partition is set to `None` (statistics should be computed
    /// for the entire plan).
    pub fn new() -> Self {
        Default::default()
    }

    /// Set the partition to compute statistics
    ///
    /// * `None` means statistics should be computed for the entire plan.
    /// * `Some(idx)` means statistics should be computed for the specified
    ///   partition index.
    pub fn set_partition(&mut self, partition: Option<usize>) {
        self.partition = partition;
    }

    /// Builder Style API for [`Self::set_partition`]
    pub fn with_partition(mut self, partition: Option<usize>) -> Self {
        self.set_partition(partition);
        self
    }

    /// Return the partition to compute statistics
    pub fn partition(&self) -> Option<usize> {
        self.partition
    }
}

/// Directive returned by [`ExecutionPlan::child_stats_requests`] describing
/// how the [`StatisticsContext`] should obtain each child's statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildStats {
    /// Compute the child's statistics at this partition (`None` = overall).
    At(Option<usize>),
    /// Skip this child; the parent does not need its statistics. A placeholder
    /// [`Statistics::new_unknown`] is supplied in its slot.
    Skip,
}

/// The statistics of the nodes met within [`kept`], by a node's address. The node is held with
/// them, so its address is its own as long as they are kept.
type Kept = HashMap<(usize, Option<usize>), (Arc<dyn ExecutionPlan>, Arc<Statistics>)>;

thread_local! {
    static KEPT: RefCell<Option<Kept>> = const { RefCell::new(None) };
}

/// Runs `f`, in which a node's statistics are worked out once however many contexts ask for them.
///
/// An optimizer rule asks each node of a plan for its inputs' statistics, in a context of its own:
/// without this each asking walks to the leaves, the depth of the plan times over. For a rule that
/// ends on the thread it began on; what is kept goes when it ends.
pub fn kept<R>(f: impl FnOnce() -> R) -> R {
    struct Before(Option<Kept>);
    impl Drop for Before {
        fn drop(&mut self) {
            let before = self.0.take();
            let ended = KEPT.with(|kept| kept.replace(before));
            // (dropped once the cell is free: a plan may end with it)
            drop(ended);
        }
    }
    let _before = Before(KEPT.with(|kept| kept.replace(Some(Kept::new()))));
    f()
}

/// What is kept of `plan`.
fn known(plan: &dyn ExecutionPlan, partition: Option<usize>) -> Option<Arc<Statistics>> {
    let address = plan as *const dyn ExecutionPlan as *const () as usize;
    KEPT.with(|kept| {
        let kept = kept.borrow();
        let (held, statistics) = kept.as_ref()?.get(&(address, partition))?;
        // (a node and its first field have one address, and are of two types)
        std::ptr::eq(held.as_ref(), plan).then(|| Arc::clone(statistics))
    })
}

/// Keeps `statistics` of `plan`, within [`kept`].
fn keep(
    plan: &Arc<dyn ExecutionPlan>,
    partition: Option<usize>,
    statistics: &Arc<Statistics>,
) {
    let address = Arc::as_ptr(plan) as *const () as usize;
    KEPT.with(|kept| {
        if let Some(kept) = kept.borrow_mut().as_mut() {
            kept.insert(
                (address, partition),
                (Arc::clone(plan), Arc::clone(statistics)),
            );
        }
    });
}

/// Owns the bottom-up traversal and per-walk memoization cache for statistics
/// computation. Call [`StatisticsContext::compute`] to walk a plan tree.
pub struct StatisticsContext {
    cache: Rc<RefCell<StatsCache>>,
}

impl Default for StatisticsContext {
    fn default() -> Self {
        Self::new()
    }
}

impl StatisticsContext {
    /// Creates a context with an empty cache.
    pub fn new() -> Self {
        Self {
            cache: Rc::new(RefCell::new(StatsCache::default())),
        }
    }

    /// Clears the memoization cache.
    ///
    /// The cache is keyed by raw plan-node pointers, which are only stable
    /// while the current plan tree is alive. Reset between optimizer passes
    /// (which rewrite the plan) when reusing one context across them, so stale
    /// pointer keys cannot collide.
    pub fn reset_cache(&self) {
        self.cache.borrow_mut().0.clear();
    }

    /// Computes statistics for `plan`, resolving children first and passing
    /// the results to [`ExecutionPlan::statistics_from_inputs`].
    ///
    /// When `args.partition()` is `Some(idx)`, `idx` is validated against the
    /// plan's partition count.
    pub fn compute(
        &self,
        plan: &dyn ExecutionPlan,
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let partition = args.partition();

        if let Some(idx) = partition {
            let partition_count = plan.properties().partitioning.partition_count();
            assert_or_internal_err!(
                idx < partition_count,
                "Invalid partition index: {}, the partition count is {}",
                idx,
                partition_count
            );
        }

        if let Some(cached) = self.cache.borrow().get(plan, partition) {
            return Ok(Arc::clone(cached));
        }
        if let Some(known) = known(plan, partition) {
            return Ok(known);
        }

        let children = plan.children();
        let requests = plan.child_stats_requests(partition);
        assert_eq_or_internal_err!(
            requests.len(),
            children.len(),
            "{} child_stats_requests returned {} entries for {} children",
            plan.name(),
            requests.len(),
            children.len()
        );
        let child_stats = children
            .iter()
            .zip(requests)
            .map(|(child, directive)| match directive {
                ChildStats::At(p) => {
                    let args = StatisticsArgs::new().with_partition(p);
                    let statistics = self.compute(child.as_ref(), &args)?;
                    keep(child, p, &statistics);
                    Ok(statistics)
                }
                ChildStats::Skip => {
                    Ok(Arc::new(Statistics::new_unknown(child.schema().as_ref())))
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let result = plan.statistics_from_inputs(&child_stats, args)?;
        self.cache
            .borrow_mut()
            .insert(plan, partition, Arc::clone(&result));
        Ok(result)
    }
}

#[cfg(all(test, feature = "test_utils"))]
mod tests {
    use super::*;
    use crate::coalesce_partitions::CoalescePartitionsExec;
    use crate::test::exec::StatisticsExec;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{ColumnStatistics, stats::Precision};

    fn make_stats_leaf(num_rows: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let col_stats = vec![ColumnStatistics {
            null_count: Precision::Exact(0),
            max_value: Precision::Absent,
            min_value: Precision::Absent,
            sum_value: Precision::Absent,
            distinct_count: Precision::Absent,
            byte_size: Precision::Absent,
        }];
        Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Exact(num_rows),
                total_byte_size: Precision::Absent,
                column_statistics: col_stats,
            },
            schema,
        ))
    }

    #[test]
    fn coalesce_returns_overall_stats_for_any_partition() {
        let leaf = make_stats_leaf(100);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(leaf));

        let ctx = StatisticsContext::new();
        let stats = ctx
            .compute(
                plan.as_ref(),
                &StatisticsArgs::new().with_partition(Some(0)),
            )
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Exact(100));

        let stats_none = ctx.compute(plan.as_ref(), &StatisticsArgs::new()).unwrap();
        assert_eq!(stats_none.num_rows, Precision::Exact(100));
    }

    #[test]
    fn context_caches_within_walk() {
        let leaf = make_stats_leaf(42);
        let ctx = StatisticsContext::new();
        let args = StatisticsArgs::new();

        let s1 = ctx.compute(leaf.as_ref(), &args).unwrap();
        assert!(!ctx.cache.borrow().0.is_empty());

        let s2 = ctx.compute(leaf.as_ref(), &args).unwrap();
        assert!(Arc::ptr_eq(&s1, &s2));
    }

    #[test]
    fn reset_cache_clears_entries() {
        let leaf = make_stats_leaf(10);
        let ctx = StatisticsContext::new();
        let _ = ctx.compute(leaf.as_ref(), &StatisticsArgs::new()).unwrap();
        assert!(!ctx.cache.borrow().0.is_empty());
        ctx.reset_cache();
        assert!(ctx.cache.borrow().0.is_empty());
    }

    #[test]
    fn a_nodes_statistics_are_worked_out_once_while_kept() -> Result<()> {
        let leaf: Arc<dyn ExecutionPlan> = make_stats_leaf(7);
        let top = CoalescePartitionsExec::new(Arc::clone(&leaf));
        let asked = |plan: &dyn ExecutionPlan| {
            StatisticsContext::new().compute(plan, &StatisticsArgs::new())
        };
        let (first, again) = kept(|| -> Result<_> {
            asked(&top)?;
            Ok((asked(leaf.as_ref())?, asked(leaf.as_ref())?))
        })?;
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(first.num_rows, Precision::Exact(7));
        // Nothing is kept after it, nor where nobody asked for that
        asked(&top)?;
        assert!(!Arc::ptr_eq(&first, &asked(leaf.as_ref())?));
        // One within another ends alone
        kept(|| -> Result<_> {
            asked(&top)?;
            let outer = asked(leaf.as_ref())?;
            kept(|| assert!(known(leaf.as_ref(), None).is_none()));
            assert!(Arc::ptr_eq(&outer, &asked(leaf.as_ref())?));
            Ok(())
        })
    }
}
