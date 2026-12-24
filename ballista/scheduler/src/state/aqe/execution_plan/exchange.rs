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

use super::DetachedState;
use ballista_core::execution_plans::{
    CoalescePlan, SkewJoinPlan, stats_for_partition, stats_for_partitions,
};
use ballista_core::serde::scheduler::PartitionLocation;
use datafusion::common::{ColumnStatistics, ScalarValue};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_plan::Statistics;
use datafusion::{
    common::tree_node::TreeNodeRecursion,
    error::{DataFusionError, Result},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
        Partitioning, PlanProperties, apply_expression_roots,
    },
};
use log::trace;
use parking_lot::Mutex;
use std::ops::Deref;
use std::sync::{Arc, OnceLock, atomic::AtomicI64};

/// Range-partition boundaries recovered from an
/// `UnorderedRangeRepartitionExec` / `OrderedRangeRepartitionExec` upstream
/// of this exchange. Written after the range-repartition-producing stage
/// completes and its runtime-stats sketches are merged; read at
/// task-specialization time to build per-downstream-partition range filters
/// (see `PerPartitionFilterExec`).
///
/// `cuts` are `K - 1` monotone boundaries expressed in the value space
/// of `routing_expr`; downstream partition `k` owns `[cuts[k-1], cuts[k])`
/// with virtual `-∞`/`+∞` sentinels on the ends (matching the range
/// repartition's write-side convention). `routing_expr` is the same
/// expression the range repartition routes on so the filter is symmetric
/// with the writer's placement decision.
#[derive(Clone, Debug)]
pub struct RangeRepartitionRouting {
    pub cuts: Vec<ScalarValue>,
    /// Which end of the order holds the NULL run, carried with the cuts so
    /// the file router and the read-side filter cannot disagree about it.
    pub nulls_first: bool,
    pub routing_expr: Arc<dyn PhysicalExpr>,
}

/// Execution plan representing an exchange/shuffle boundary used by the
/// scheduler during adaptive query execution (AQE).
///
/// `ExchangeExec` acts as a placeholder for a shuffle: it holds the child
/// `input` plan and, when available, the resolved shuffle metadata in
/// `shuffle_partitions`. The scheduler uses the information stored here to
/// decide stage execution and to compute partition statistics without
/// executing the plan directly.
///
/// Note: this type implements DataFusion's `ExecutionPlan` trait but returns
/// an error from `execute` because it is not directly runnable.
#[derive(Debug)]
pub struct ExchangeExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    pub(crate) partitioning: Option<Partitioning>,
    pub(crate) plan_id: usize,
    stage_id: Arc<AtomicI64>,

    /// first vector is target representing target partitioning
    /// (to be called on shuffle read side,  fn execute( partition: usize ...)
    /// will be used as key.
    /// second vector represents exchange files, their locations,
    ///
    /// the so the len of `shuffle_partitions` vector is equal to number
    /// partitions after partitioning, the len of each vector item
    /// can not be assumed.
    shuffle_partitions: Arc<Mutex<Option<Vec<Vec<PartitionLocation>>>>>,

    /// The properties and input ordering from when the stage launched, set in
    /// [`Self::set_stage_id`]. They describe what the stage writes, so the
    /// exchange reports these even if a replan changes its input. Copies that
    /// read the same stage share this.
    launched: Arc<OnceLock<Launched>>,

    /// Per-column statistics the stage's tasks reported for everything they
    /// wrote, one entry per output column. Set alongside `shuffle_partitions`
    /// when the stage completes, and shared with clones the same way.
    column_statistics: Arc<Mutex<Option<Vec<ColumnStatistics>>>>,

    /// Per-stage coalesce decision attached to this Exchange by
    /// `CoalescePartitionsRule` before adapter conversion.
    ///
    /// `None` means: build the SR with `try_new` (M-partition, no coalesce).
    /// `Some(cp)` means: build the SR with `try_new_coalesced(cp)` so the
    /// reader exposes K = `cp.groups.len()` partitions, each backed by the
    /// upstream-index range described by the corresponding `PartitionGroup`.
    ///
    /// Wrapped in `Arc<Mutex<…>>` so `with_new_children` can clone the slot
    /// alongside the Exchange, keeping rule decisions in sync across
    /// transform-rebuilt parent chains. Same pattern as `shuffle_partitions`.
    coalesce: Arc<Mutex<Option<Arc<CoalescePlan>>>>,
    skew_join: Arc<Mutex<Option<Arc<SkewJoinPlan>>>>,

    /// Range-partition boundaries recovered at runtime from an upstream
    /// range-repartition op (URRE or ORRE). Stored when
    /// the range-repartition-producing stage completes and its per-sub-part
    /// quantile sketches have been merged. Read at task-specialization time
    /// to build `PerPartitionFilterExec` predicates for downstream stage `N+1`.
    ///
    /// `None` on any exchange that isn't downstream of a range repartition
    range_repartition_routing: Arc<Mutex<Option<RangeRepartitionRouting>>>,

    /// this disables stage from running even it would be suitable to run.
    ///
    /// the main reason for this property this is to allow rules to override
    /// stage execution logic, and to support making more complex
    /// stage run decisions.
    pub(crate) inactive_stage: bool,

    /// Indicates that this exchange is broadcast exchange,
    /// usually used in broadcast joins.
    /// CollectLeft HashJoin equivalent in datafusion
    pub(crate) broadcast: bool,
}

/// See `ExchangeExec::launched`.
#[derive(Clone, Debug)]
pub(super) struct Launched {
    properties: Arc<PlanProperties>,
    input_ordering: Option<LexOrdering>,
}

impl ExchangeExec {
    /// Creates a new `ExchangeExec` with default stage ID (-1) and empty
    /// partition set. The stage ID and partitions should be resolved
    /// before the exchange participates in AQE rules.
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        partitioning: Option<Partitioning>,
        plan_id: usize,
    ) -> Self {
        Self::new_with_details(
            input,
            partitioning,
            plan_id,
            Arc::new(AtomicI64::new(-1)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            false,
            false,
        )
    }
    /// new broadcast exchange
    pub fn new_broadcast(
        input: Arc<dyn ExecutionPlan>,
        partitioning: Option<Partitioning>,
        plan_id: usize,
    ) -> Self {
        Self::new_with_details(
            input,
            partitioning,
            plan_id,
            Arc::new(AtomicI64::new(-1)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            true,
            false,
        )
    }

    /// This exchange as a broadcast, which every partition of the stage that
    /// reads it reads whole, sharing its stage's state.
    pub fn to_broadcast(&self, plan_id: usize) -> Self {
        Self::new_with_details(
            self.input.clone(),
            None,
            plan_id,
            self.stage_id.clone(),
            self.shuffle_partitions.clone(),
            self.column_statistics.clone(),
            self.coalesce.clone(),
            self.range_repartition_routing.clone(),
            true,
            self.inactive_stage,
        )
    }

    /// Creates a new `ExchangeExec` with explicitly-provided stage ID and
    /// partition storage. Used by the AQE rule infrastructure to construct
    /// exchanges that share atomic state with the enclosing `AdaptivePlanner`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_details(
        input: Arc<dyn ExecutionPlan>,
        partitioning: Option<Partitioning>,
        plan_id: usize,
        stage_id: Arc<AtomicI64>,
        stage_partitions: Arc<Mutex<Option<Vec<Vec<PartitionLocation>>>>>,
        column_statistics: Arc<Mutex<Option<Vec<ColumnStatistics>>>>,
        coalesce: Arc<Mutex<Option<Arc<CoalescePlan>>>>,
        range_repartition_routing: Arc<Mutex<Option<RangeRepartitionRouting>>>,
        broadcast: bool,
        inactive_stage: bool,
    ) -> Self {
        let plan_partitioning = match (partitioning.as_ref(), broadcast) {
            (Some(partitioning), false) => partitioning.clone(),
            (None, false) => input.output_partitioning().clone(),
            (_, true) => Partitioning::UnknownPartitioning(1),
        };
        // An exchange redistributes rows, so a constant that only holds within
        // each input partition does not hold afterwards. Keeping it lets
        // `EnforceSorting` drop sort keys that are no longer constant — a
        // `UNION ALL` branch projecting a literal, reshuffled by hash on that
        // same column. `RepartitionExec` clears them for the same reason.
        let mut eq_properties = input.properties().eq_properties.clone();
        eq_properties.clear_per_partition_constants();
        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            plan_partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));

        Self {
            input,
            properties,
            plan_id,
            stage_id,
            shuffle_partitions: stage_partitions,
            launched: Arc::new(OnceLock::new()),
            column_statistics,
            partitioning,
            coalesce,
            skew_join: Arc::new(Mutex::new(None)),
            range_repartition_routing,
            inactive_stage,
            broadcast,
        }
    }

    /// Indicates that partitions have been resolved
    ///
    /// If partitions has been resolved, current stage has
    /// finished and new one could be started.
    /// Unresolved shuffle could be  replaced with shuffle read.
    pub fn shuffle_created(&self) -> bool {
        self.shuffle_partitions.lock().is_some()
    }

    /// Resolves and stores the shuffle partitions for this exchange operation.
    ///
    /// This method should be called once the partitions for the shuffle have been determined.
    /// After calling this method, `shuffle_created()` will return `true` and the stored
    /// partitions can be retrieved via `shuffle_partitions()`.
    ///
    /// # Arguments
    ///
    /// * `partitions` - A vector of partition vectors, where each inner vector contains
    ///   the `PartitionLocation`s for a shuffle partition.
    pub fn resolve_shuffle_partitions(&self, partitions: Vec<Vec<PartitionLocation>>) {
        self.shuffle_partitions.lock().replace(partitions);
    }

    /// Stores the per-column statistics the stage reported for its output, one
    /// entry per column of this exchange's schema. They are reported only once
    /// the shuffle partitions are resolved too.
    pub fn resolve_column_statistics(&self, column_statistics: Vec<ColumnStatistics>) {
        self.column_statistics.lock().replace(column_statistics);
    }

    /// Checks whether the shuffle partitions have been resolved.
    ///
    /// Returns `true` if partitions have been resolved, indicating that the current stage
    /// has finished and a new stage can be started. An unresolved shuffle can be replaced
    /// with a shuffle read operation.
    ///
    /// # Returns
    ///
    /// `true` if `shuffle_partitions` contains a value, `false` otherwise.
    pub fn shuffle_partitions(&self) -> Option<Vec<Vec<PartitionLocation>>> {
        self.shuffle_partitions.lock().clone()
    }

    /// Flattens partition locations into single vector,
    /// this method is usually used when we want to collect partitions
    /// to form a broadcast join
    pub(crate) fn shuffle_partitions_flattened(&self) -> Vec<PartitionLocation> {
        let partitions = self.shuffle_partitions.lock().clone().unwrap_or_default();
        partitions.into_iter().flatten().collect()
    }

    /// Sets the stage id running this exchange and saves its current
    /// properties, see `launched`.
    pub fn set_stage_id(&self, id: usize) {
        let _ = self.launched.set(Launched {
            properties: Arc::clone(&self.properties),
            input_ordering: self.input.output_ordering().cloned(),
        });
        self.stage_id
            .store(id as i64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Returns the stage ID assigned to this exchange, or `None` if the
    /// stage has not yet been resolved (initial value -1).
    pub fn stage_id(&self) -> Option<usize> {
        let stage_id = self.stage_id.load(std::sync::atomic::Ordering::Relaxed);

        if stage_id >= 0 {
            Some(stage_id as usize)
        } else {
            None
        }
    }

    /// Attach the paired mapper ranges selected for this join input.
    pub fn set_skew_join(&self, sp: Arc<SkewJoinPlan>) {
        self.skew_join.lock().replace(sp);
    }

    /// Returns the attached `SkewJoinPlan`, if `set_skew_join` was called.
    pub fn skew_join(&self) -> Option<Arc<SkewJoinPlan>> {
        self.skew_join.lock().clone()
    }

    /// Returns a reference to the input (child) execution plan.
    /// Whether every partition of the stage that reads this exchange reads it
    /// whole.
    pub fn is_broadcast(&self) -> bool {
        self.broadcast
    }

    /// Whether the stage this exchange ends is held back from running. See
    /// [`Self::with_inactive_stage`].
    pub fn is_inactive_stage(&self) -> bool {
        self.inactive_stage
    }

    /// The shuffle partitioning this exchange writes, or `None` for one that
    /// keeps its input's.
    pub fn partitioning(&self) -> Option<&Partitioning> {
        self.partitioning.as_ref()
    }

    /// The id that identifies this exchange in its job's plan.
    pub fn plan_id(&self) -> usize {
        self.plan_id
    }

    /// This exchange, sharing its stage's state, with its stage held back
    /// from running (`inactive`) or released. A held stage doesn't run even
    /// when its inputs are ready, so a rule can decide on it later, after
    /// other stages finish.
    pub fn with_inactive_stage(&self, inactive: bool) -> Self {
        let mut exchange = Self::new_with_details(
            self.input.clone(),
            self.partitioning.clone(),
            self.plan_id,
            self.stage_id.clone(),
            self.shuffle_partitions.clone(),
            self.column_statistics.clone(),
            self.coalesce.clone(),
            self.range_repartition_routing.clone(),
            self.broadcast,
            inactive,
        );
        exchange.skew_join = self.skew_join.clone();
        exchange.launched = self.launched.clone();
        exchange
    }

    /// This exchange as another reader of `canonical`'s stage, for a subplan
    /// that appears more than once in the job's plan. The stage runs once
    /// and both read the same shuffle output.
    ///
    /// What the stage writes is taken from `canonical`: its input, its
    /// partitioning, and the shared stage id, shuffle partitions, column
    /// statistics and range routing. How each consumer reads that output is
    /// its own: this exchange keeps its `plan_id` and inactive flag, and gets
    /// fresh coalesce and skew-join slots, since each consuming stage decides
    /// those for its own alignment group.
    pub(crate) fn share_stage_of(&self, canonical: &ExchangeExec) -> Self {
        let mut exchange = Self::new_with_details(
            canonical.input.clone(),
            canonical.partitioning.clone(),
            self.plan_id,
            canonical.stage_id.clone(),
            canonical.shuffle_partitions.clone(),
            canonical.column_statistics.clone(),
            Arc::new(Mutex::new(None)),
            canonical.range_repartition_routing.clone(),
            canonical.broadcast,
            self.inactive_stage,
        );
        exchange.launched = canonical.launched.clone();
        exchange
    }

    /// This exchange, over its input, with copies of its stage's state
    /// from `state`, which exchanges sharing that state share too.
    pub(crate) fn detached(&self, state: &mut DetachedState) -> Self {
        let mut exchange = Self::new_with_details(
            self.input.clone(),
            self.partitioning.clone(),
            self.plan_id,
            state.stage_ids.of(&self.stage_id),
            state.shuffle_partitions.of(&self.shuffle_partitions),
            state.column_statistics.of(&self.column_statistics),
            state.coalesce.of(&self.coalesce),
            state
                .range_repartition_routing
                .of(&self.range_repartition_routing),
            self.broadcast,
            self.inactive_stage,
        );
        exchange.skew_join = state.skew_join.of(&self.skew_join);
        exchange.launched = state.launched.of(&self.launched);
        exchange
    }

    /// Identifies the stage state this exchange shares with its other
    /// readers, for grouping exchanges by stage.
    pub(crate) fn stage_handle(&self) -> *const () {
        Arc::as_ptr(&self.stage_id) as *const ()
    }

    /// The plan whose output this exchange shuffles.
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The input's ordering. Once the stage has launched, this is the ordering
    /// it launched with, even if a replan changes the input.
    pub fn input_ordering(&self) -> Option<&LexOrdering> {
        match self.launched.get() {
            Some(launched) => launched.input_ordering.as_ref(),
            None => self.input.output_ordering(),
        }
    }

    /// Attaches a `CoalescePlan` to this Exchange. The adapter consumes the
    /// plan when converting Exchange → ShuffleReader: a Some value triggers
    /// `try_new_coalesced` (K-partition reader); None uses `try_new`
    /// (M-partition reader). Idempotent overwrite.
    pub fn set_coalesce(&self, cp: Arc<CoalescePlan>) {
        self.coalesce.lock().replace(cp);
    }

    /// Returns the attached `CoalescePlan`, if `set_coalesce` was called.
    pub fn coalesce(&self) -> Option<Arc<CoalescePlan>> {
        self.coalesce.lock().clone()
    }

    /// Publishes range-repartition-recovered range boundaries on this
    /// exchange. Called from
    /// `AdaptiveExecutionGraph::maybe_range_repartition_overlap_remap` once
    /// the upstream range-repartition stage completes and its per-sub-part
    /// quantile sketches have been merged into `K - 1` monotone cuts.
    /// Idempotent overwrite matches the `set_coalesce` pattern.
    pub fn resolve_range_repartition_routing(&self, routing: RangeRepartitionRouting) {
        self.range_repartition_routing.lock().replace(routing);
    }

    /// Returns the range-repartition routing info if
    /// `resolve_range_repartition_routing` has fired. Consumers use
    /// `Some(_)` as the signal that this exchange is downstream of a range
    /// repartition and its tasks need per-partition range filters.
    pub fn range_repartition_routing(&self) -> Option<RangeRepartitionRouting> {
        self.range_repartition_routing.lock().clone()
    }
}

impl DisplayAs for ExchangeExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "ExchangeExec: partitioning={}, plan_id={}, stage_id={}, stage_resolved={}",
                    self.partitioning
                        .as_ref()
                        .map(|p| p.to_string())
                        .unwrap_or_else(|| "None".to_string()),
                    self.plan_id,
                    self.stage_id()
                        .map(|stage_id| format!("{}", stage_id))
                        .unwrap_or_else(|| "pending".to_string()),
                    self.shuffle_created(),
                )?;
                if let Some(cp) = self.coalesce.lock().as_ref() {
                    write!(
                        f,
                        ", coalesce={} of {}",
                        cp.groups.len(),
                        cp.upstream_partition_count,
                    )?;
                }
                if let Some(r) = self.range_repartition_routing.lock().as_ref() {
                    write!(f, ", range_repartition_cuts={}", r.cuts.len())?;
                }
                if let Some(sp) = self.skew_join.lock().as_ref() {
                    write!(
                        f,
                        ", skew_join={} of {}",
                        sp.shards.len(),
                        sp.upstream_partition_count,
                    )?;
                }
                if self.broadcast {
                    write!(f, ", broadcast=true",)?
                }
                Ok(())
            }
            DisplayFormatType::TreeRender => {
                writeln!(
                    f,
                    "partitioning={}",
                    self.partitioning
                        .as_ref()
                        .map(|p| p.to_string())
                        .unwrap_or_else(|| "None".to_string()),
                )?;
                writeln!(f, "plan_id={}", self.plan_id)?;
                writeln!(
                    f,
                    "stage_id={}",
                    self.stage_id()
                        .map(|stage_id| format!("({})", stage_id))
                        .unwrap_or_else(|| "pending".to_string()),
                )?;
                writeln!(f, "stage_resolved={}", self.shuffle_created())?;
                if self.broadcast {
                    writeln!(f, "broadcast=true")?;
                }
                Ok(())
            }
        }
    }
}

impl ExecutionPlan for ExchangeExec {
    fn name(&self) -> &str {
        "ExchangeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.launched
            .get()
            .map_or(&self.properties, |launched| &launched.properties)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    /// The shuffle partitioning this exchange lowers into is evaluated by the
    /// writer it becomes; the expressions are owned here and reachable nowhere
    /// else in the tree, so report them like `RepartitionExec` does.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        match &self.partitioning {
            Some(Partitioning::Hash(exprs, _)) => apply_expression_roots(exprs, f),
            Some(Partitioning::Range(range)) => apply_expression_roots(
                range.ordering().iter().map(|sort_expr| &sort_expr.expr),
                f,
            ),
            _ => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        match self.partitioning {
            Some(_) => vec![false; self.children().len()],
            None => vec![true; self.children().len()],
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() == 1 {
            let mut new_exec = Self::new_with_details(
                children[0].clone(),
                self.partitioning.clone(),
                self.plan_id,
                self.stage_id.clone(),
                // Carry the coalesce slot so a transform-rebuilt parent chain
                // doesn't lose the rule's decision.
                self.shuffle_partitions.clone(),
                self.column_statistics.clone(),
                self.coalesce.clone(),
                self.range_repartition_routing.clone(),
                self.broadcast,
                self.inactive_stage,
            );

            new_exec.skew_join = self.skew_join.clone();
            new_exec.launched = self.launched.clone();
            Ok(Arc::new(new_exec))
        } else {
            Err(DataFusionError::Plan(
                "ExchangeExec expects single child".to_owned(),
            ))
        }
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> Result<datafusion::execution::SendableRecordBatchStream> {
        Err(DataFusionError::Plan(
            "ExchangeExec does not support execution".to_owned(),
        ))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let schema = self.input.schema();
        match self.shuffle_partitions.lock().deref() {
            //
            Some(partition_locations) => {
                if let Some(idx) = partition {
                    let partition_count =
                        self.properties().partitioning.partition_count();
                    if idx >= partition_count {
                        return datafusion::common::internal_err!(
                            "Invalid partition index: {}, the partition count is {}",
                            idx,
                            partition_count
                        );
                    }
                    let stat_for_partition = stats_for_partition(
                        idx,
                        schema.fields().len(),
                        partition_locations,
                    );

                    trace!(
                        "shuffle reader at stage: {:?} and partition {} returned statistics: {:?}",
                        self.stage_id, idx, stat_for_partition
                    );
                    stat_for_partition.map(Arc::new)
                } else {
                    let mut stats_for_partitions = stats_for_partitions(
                        schema.fields().len(),
                        partition_locations
                            .iter()
                            .flatten()
                            .map(|loc| loc.partition_stats),
                    );
                    // Column statistics are totals over the stage's output, so
                    // they describe the exchange as a whole but no one
                    // partition of it.
                    if let Some(columns) = self.column_statistics.lock().as_ref()
                        && columns.len() == schema.fields().len()
                    {
                        stats_for_partitions.column_statistics = columns.clone();
                    }
                    trace!(
                        "shuffle reader at stage: {:?} returned statistics for all partitions: {:?}",
                        self.stage_id, stats_for_partitions
                    );
                    Ok(Arc::new(stats_for_partitions))
                }
            }
            None => Ok(Arc::new(Statistics::new_unknown(&schema))),
        }
    }
}

#[cfg(test)]
mod range_repartition_routing_tests {
    //! `RangeRepartitionRouting` parking on `ExchangeExec`. The AQE hook
    //! writes here at range-repartition-stage completion; task
    //! specialization reads it back at
    //! `BallistaAdapter::transform_children` time to wrap the
    //! ShuffleReader in a `PerPartitionFilterExec`. Neither side is
    //! exercised end-to-end without the URRE-inserting rule (a follow-up
    //! PR), so tests here cover the slot itself: roundtrip through
    //! `resolve_range_repartition_routing` → `range_repartition_routing()`,
    //! and preservation across `with_new_children`.
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::{
        ChildrenPropertiesMode, ExecutionPlan, Partitioning, ReplaceChildrenOptions,
    };

    /// Cuts as `Float64` scalars, which is what merging produces.
    fn cuts_f64<const N: usize>(values: [f64; N]) -> Vec<ScalarValue> {
        values
            .into_iter()
            .map(|v| ScalarValue::Float64(Some(v)))
            .collect()
    }

    fn v_source() -> Arc<dyn ExecutionPlan> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, false)]));
        let memory =
            Arc::new(MemorySourceConfig::try_new(&[vec![]], schema, None).unwrap());
        Arc::new(DataSourceExec::new(memory))
    }

    fn v_routing_expr() -> Arc<dyn PhysicalExpr> {
        let schema = v_source().schema();
        col("v", schema.as_ref()).unwrap()
    }

    fn sample_routing() -> RangeRepartitionRouting {
        RangeRepartitionRouting {
            cuts: cuts_f64([10.0, 20.0, 30.0]),
            nulls_first: true,
            routing_expr: v_routing_expr(),
        }
    }

    #[test]
    fn range_repartition_routing_unresolved_returns_none() {
        let exchange = ExchangeExec::new(v_source(), None, 42);
        assert!(exchange.range_repartition_routing().is_none());
    }

    #[test]
    fn resolve_range_repartition_routing_roundtrips() {
        let exchange = ExchangeExec::new(v_source(), None, 42);
        exchange.resolve_range_repartition_routing(sample_routing());
        let recovered = exchange
            .range_repartition_routing()
            .expect("routing must be Some after resolve");
        assert_eq!(recovered.cuts, cuts_f64([10.0, 20.0, 30.0]));
    }

    #[test]
    fn resolve_range_repartition_routing_overwrites_prior_value() {
        // Idempotent-overwrite semantics match `set_coalesce`.
        let exchange = ExchangeExec::new(v_source(), None, 42);
        exchange.resolve_range_repartition_routing(sample_routing());
        exchange.resolve_range_repartition_routing(RangeRepartitionRouting {
            cuts: cuts_f64([100.0]),
            nulls_first: true,
            routing_expr: v_routing_expr(),
        });
        let recovered = exchange.range_repartition_routing().unwrap();
        assert_eq!(recovered.cuts, cuts_f64([100.0]), "second resolve wins");
    }

    /// `with_new_children` must carry the routing slot through: transform
    /// passes that rebuild the parent chain would otherwise silently drop
    /// range boundaries the scheduler already parked here.
    #[test]
    fn with_new_children_preserves_range_repartition_routing() {
        let partitioning = Some(Partitioning::UnknownPartitioning(4));
        let exchange = Arc::new(ExchangeExec::new(v_source(), partitioning, 42));
        exchange.resolve_range_repartition_routing(sample_routing());

        // Rebuild with a fresh (equivalent-schema) child.
        let rebuilt = exchange
            .clone()
            .replace_children(
                vec![v_source()],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();
        let rebuilt_exchange = rebuilt
            .downcast_ref::<ExchangeExec>()
            .expect("with_new_children must return an ExchangeExec");
        let recovered = rebuilt_exchange
            .range_repartition_routing()
            .expect("routing must survive with_new_children");
        assert_eq!(recovered.cuts, cuts_f64([10.0, 20.0, 30.0]));
    }
}

#[cfg(test)]
mod column_statistics_tests {
    //! The stage's per-column output statistics parked on `ExchangeExec`, and
    //! what `partition_statistics` reports from them.
    use super::*;
    use crate::state::aqe::test::{mock_partitions_with_size, null_count_statistics};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::physical_plan::StatisticsArgs;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::statistics::StatisticsContext;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

    fn source() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]))))
    }

    /// An exchange over two partitions of 10 and 20 rows whose stage reported
    /// the given column statistics.
    fn resolved(columns: Vec<ColumnStatistics>) -> Arc<ExchangeExec> {
        let exchange = Arc::new(ExchangeExec::new(
            source(),
            Some(Partitioning::UnknownPartitioning(2)),
            0,
        ));
        exchange.resolve_column_statistics(columns);
        exchange.resolve_shuffle_partitions(
            [
                mock_partitions_with_size(10, 80),
                mock_partitions_with_size(20, 160),
            ]
            .concat(),
        );
        exchange
    }

    fn stats_of(plan: &dyn ExecutionPlan, partition: Option<usize>) -> Arc<Statistics> {
        StatisticsContext::new()
            .compute(plan, &StatisticsArgs::new().with_partition(partition))
            .unwrap()
    }

    fn null_count_of(stats: &Statistics, column: usize) -> Precision<usize> {
        stats.column_statistics[column].null_count
    }

    #[test]
    fn reports_the_stage_column_statistics_for_the_whole_exchange() {
        let stats = stats_of(resolved(null_count_statistics(&[3, 0])).as_ref(), None);

        assert_eq!(stats.num_rows, Precision::Exact(30));
        assert_eq!(null_count_of(&stats, 0), Precision::Exact(3));
        assert_eq!(null_count_of(&stats, 1), Precision::Exact(0));
    }

    // A stage total says nothing about how the nulls fell across partitions.
    #[test]
    fn leaves_a_single_partition_column_statistics_unknown() {
        let stats = stats_of(resolved(null_count_statistics(&[3, 0])).as_ref(), Some(1));

        assert_eq!(null_count_of(&stats, 0), Precision::Absent);
    }

    #[test]
    fn ignores_column_statistics_that_do_not_match_the_schema() {
        let stats = stats_of(resolved(null_count_statistics(&[3])).as_ref(), None);

        assert_eq!(stats.column_statistics.len(), 2);
        assert_eq!(null_count_of(&stats, 0), Precision::Absent);
    }

    #[test]
    fn unresolved_exchange_has_unknown_column_statistics() {
        let exchange = ExchangeExec::new(source(), None, 0);
        exchange.resolve_column_statistics(null_count_statistics(&[3, 0]));

        let stats = stats_of(&exchange, None);
        assert_eq!(null_count_of(&stats, 0), Precision::Absent);
    }

    // Rules rebuild exchanges with `with_new_children`, turn them into
    // broadcasts with `to_broadcast` and hold their stage back with
    // `with_inactive_stage`; all of them must keep the statistics.
    #[test]
    fn rebuilt_broadcast_and_inactive_exchanges_keep_the_column_statistics() {
        let exchange = resolved(null_count_statistics(&[3, 0]));

        let rebuilt = Arc::clone(&exchange)
            .replace_children(
                vec![source()],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();
        let broadcast = exchange.to_broadcast(1);
        let inactive = exchange.with_inactive_stage(true);

        for plan in [
            rebuilt,
            Arc::new(broadcast) as Arc<dyn ExecutionPlan>,
            Arc::new(inactive),
        ] {
            let stats = stats_of(plan.as_ref(), None);
            assert_eq!(null_count_of(&stats, 0), Precision::Exact(3));
        }
    }
}

#[cfg(test)]
mod shared_stage_tests {
    //! Two readers of one stage, as exchange reuse makes them.
    use super::*;
    use ballista_core::execution_plans::PartitionGroup;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::empty::EmptyExec;

    fn exchange(plan_id: usize) -> ExchangeExec {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        ExchangeExec::new(
            Arc::new(EmptyExec::new(schema)),
            Some(Partitioning::UnknownPartitioning(2)),
            plan_id,
        )
    }

    #[test]
    fn each_reader_of_a_shared_stage_coalesces_on_its_own() {
        let canonical = exchange(1);
        let reader = exchange(2).share_stage_of(&canonical);

        canonical.set_coalesce(Arc::new(CoalescePlan {
            upstream_partition_count: 2,
            groups: vec![PartitionGroup {
                upstream_indices: vec![0, 1],
            }],
        }));

        assert!(reader.coalesce().is_none());
    }
}

#[cfg(test)]
mod launched_properties_tests {
    //! A launched exchange reports the same properties after a replan.
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::{PhysicalSortExpr, expressions::Column};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{
        ChildrenPropertiesMode, ExecutionPlanProperties, ReplaceChildrenOptions,
    };

    fn source(partitions: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        Arc::new(EmptyExec::new(schema).with_partitions(partitions))
    }

    /// Four partitions, each sorted by `a`.
    fn sorted_source() -> Arc<dyn ExecutionPlan> {
        let key = PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)));
        let ordering = LexOrdering::new(vec![key]).unwrap();
        Arc::new(SortExec::new(ordering, source(4)).with_preserve_partitioning(true))
    }

    fn rebuild(
        exchange: Arc<dyn ExecutionPlan>,
        input: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        exchange
            .replace_children(
                vec![input],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap()
    }

    #[test]
    fn follows_its_input_until_its_stage_launches() {
        let exchange: Arc<dyn ExecutionPlan> =
            Arc::new(ExchangeExec::new(source(4), None, 0));
        let rebuilt = rebuild(exchange, source(1));
        assert_eq!(rebuilt.output_partitioning().partition_count(), 1);
    }

    #[test]
    fn keeps_the_launched_partitioning_when_its_input_is_rewritten() {
        let exchange = Arc::new(ExchangeExec::new(source(4), None, 0));
        exchange.set_stage_id(3);
        exchange.resolve_shuffle_partitions(vec![vec![]; 4]);

        let rebuilt = rebuild(exchange, source(1));
        assert_eq!(rebuilt.output_partitioning().partition_count(), 4);
        let rebuilt = rebuild(rebuilt, source(2));
        assert_eq!(rebuilt.output_partitioning().partition_count(), 4);
    }

    /// Covers a replan that removes a sort, and one that adds a sort.
    #[test]
    fn keeps_the_launched_ordering_when_its_input_is_rewritten() {
        for (launched, rewritten, sorted) in [
            (sorted_source(), source(4), true),
            (source(4), sorted_source(), false),
        ] {
            let exchange = Arc::new(ExchangeExec::new(launched, None, 0));
            exchange.set_stage_id(3);

            let rebuilt = rebuild(exchange, rewritten);
            assert_eq!(rebuilt.output_ordering().is_some(), sorted);
            let rebuilt = rebuilt.downcast_ref::<ExchangeExec>().unwrap();
            assert_eq!(rebuilt.input_ordering().is_some(), sorted);
        }
    }

    #[test]
    fn copies_that_share_the_stage_keep_the_launched_partitioning() {
        let exchange = ExchangeExec::new(source(4), None, 0);
        exchange.set_stage_id(3);
        let held = exchange.with_inactive_stage(true);
        let held = rebuild(Arc::new(held), source(1));
        assert_eq!(held.output_partitioning().partition_count(), 4);

        // An exchange that reuses the stage reports 4 partitions too.
        let canonical = rebuild(Arc::new(exchange), source(1));
        let canonical = canonical.downcast_ref::<ExchangeExec>().unwrap();
        let reader = ExchangeExec::new(source(1), None, 1).share_stage_of(canonical);
        assert_eq!(reader.properties().partitioning.partition_count(), 4);
    }

    #[test]
    fn a_detached_copy_keeps_the_launched_partitioning() {
        let exchange = ExchangeExec::new(source(4), None, 0);
        exchange.set_stage_id(3);
        let rewritten = rebuild(Arc::new(exchange), source(1));

        let copy = DetachedState::default().detach(&rewritten).unwrap();
        assert_eq!(copy.output_partitioning().partition_count(), 4);
    }

    /// Launching a copy leaves the original following its input.
    #[test]
    fn launching_a_detached_copy_does_not_launch_the_original() {
        let exchange: Arc<dyn ExecutionPlan> =
            Arc::new(ExchangeExec::new(source(4), None, 0));
        let copy = DetachedState::default().detach(&exchange).unwrap();
        copy.downcast_ref::<ExchangeExec>().unwrap().set_stage_id(3);

        let rebuilt_copy = rebuild(copy, source(1));
        assert_eq!(rebuilt_copy.output_partitioning().partition_count(), 4);
        let rebuilt = rebuild(exchange, source(1));
        assert_eq!(rebuilt.output_partitioning().partition_count(), 1);
    }

    #[test]
    fn a_broadcast_of_a_launched_exchange_reports_one_partition() {
        let exchange = ExchangeExec::new(source(4), None, 0);
        exchange.set_stage_id(3);
        let broadcast = exchange.to_broadcast(1);
        assert_eq!(broadcast.properties().partitioning.partition_count(), 1);
    }
}
