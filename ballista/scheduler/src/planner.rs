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

//! Distributed query execution

use std::collections::HashMap;
use std::sync::Arc;

use crate::cache::is_external_stage_id;
use ballista_core::JobId;
use ballista_core::config::BallistaConfig;
use ballista_core::error::{BallistaError, Result};
use ballista_core::execution_plans::ShuffleWriter;
use ballista_core::execution_plans::sort_shuffle::{ShuffleRouting, SortShuffleConfig};
use ballista_core::{
    execution_plans::{
        PartitionIdRepartitionExec, RangeShuffleReaderExec, ShuffleReaderExec,
        ShuffleWriterExec, SortShuffleWriterExec, UnresolvedShuffleExec,
    },
    serde::scheduler::PartitionLocation,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_plan::StatisticsArgs;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsContext;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, Partitioning, ReplaceChildrenOptions,
    replace_children_if_necessary,
};
use log::debug;

use crate::physical_optimizer::join_selection::{
    collect_left_broadcast_safe, should_swap_join_order,
};
use crate::state::task_builder::branch_splits;

type PartialQueryStageResult = (Arc<dyn ExecutionPlan>, Vec<Arc<dyn ShuffleWriter>>);

/// Trait for breaking an execution plan into distributed query stages.
///
/// The planner creates a DAG of stages where each stage can be executed
/// independently once its input stages are complete.
pub trait DistributedPlanner {
    /// Returns a vector of ExecutionPlans, where the root node is a [`ShuffleWriter`].
    ///
    /// Plans that depend on the input of other plans will have leaf nodes of type
    /// [`UnresolvedShuffleExec`]. A shuffle writer is created whenever the
    /// partitioning changes.
    fn plan_query_stages<'a>(
        &'a mut self,
        job_id: &'a JobId,
        execution_plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Vec<Arc<dyn ShuffleWriter>>>;
}

/// Default implementation of [`DistributedPlanner`].
///
/// Breaks execution plans into stages at shuffle boundaries (repartition, coalesce).
pub struct DefaultDistributedPlanner {
    /// Counter for generating unique stage IDs.
    next_stage_id: usize,
    /// Optimizer rule for re-enforcing distribution and sort requirements after
    /// stage splitting.
    optimizer_ensure_requirements: EnsureRequirements,
}

impl DefaultDistributedPlanner {
    /// Creates a new `DefaultDistributedPlanner`.
    pub fn new() -> Self {
        Self {
            next_stage_id: 0,
            // when plan is broken into stages some sorting information may get lost in the process
            // thus stage re-optimisation is needed to adjust sort information
            optimizer_ensure_requirements:
                datafusion::physical_optimizer::ensure_requirements::EnsureRequirements::default(),
        }
    }
}

impl Default for DefaultDistributedPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl DistributedPlanner for DefaultDistributedPlanner {
    /// Returns a vector of ExecutionPlans, where the root node is a shuffle writer.
    /// Plans that depend on the input of other plans will have leaf nodes of type [UnresolvedShuffleExec].
    /// A shuffle writer is created whenever the partitioning changes.
    fn plan_query_stages<'a>(
        &'a mut self,
        job_id: &'a JobId,
        execution_plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Vec<Arc<dyn ShuffleWriter>>> {
        debug!("Planning query stages for job: [{job_id}]");
        let (new_plan, mut stages) =
            self.plan_query_stages_internal(job_id, execution_plan, config)?;
        stages.push(create_shuffle_writer_with_config(
            job_id,
            self.next_stage_id(),
            new_plan,
            None,
            config,
        )?);
        Ok(stages)
    }
}

impl DefaultDistributedPlanner {
    /// Returns a potentially modified version of the input execution_plan along with the resulting query stages.
    /// This function is needed because the input execution_plan might need to be modified, but it might not hold a
    /// complete query stage (its parent might also belong to the same stage)
    fn plan_query_stages_internal<'a>(
        &'a mut self,
        job_id: &'a JobId,
        execution_plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<PartialQueryStageResult> {
        // Apply broadcast-join promotion before recursing.
        let execution_plan = Self::maybe_promote_to_broadcast(execution_plan, config)?;

        // recurse down and replace children
        if execution_plan.children().is_empty() {
            return Ok((execution_plan, vec![]));
        }

        // Broadcast-join lowering: HashJoinExec(CollectLeft) gets its own
        // controlled recursion so the build side is written as a broadcast stage.
        if let Some(hash_join) = execution_plan.downcast_ref::<HashJoinExec>()
            && *hash_join.partition_mode() == PartitionMode::CollectLeft
        {
            // Build subtree: peel CoalescePartitionsExec if present, then
            // recurse to lower its internal stages.
            let mut build = hash_join.left().clone();
            if let Some(coalesce) = build.downcast_ref::<CoalescePartitionsExec>() {
                build = coalesce.children()[0].clone();
            }
            let (build, mut stages) =
                self.plan_query_stages_internal(job_id, build, config)?;
            let build_partitions =
                build.properties().output_partitioning().partition_count();

            let build_writer = create_shuffle_writer_with_config(
                job_id,
                self.next_stage_id(),
                build,
                None,
                config,
            )?;
            let broadcast_left = Arc::new(UnresolvedShuffleExec::new_broadcast(
                build_writer.stage_id(),
                build_writer.schema(),
                build_partitions,
            ));
            stages.push(build_writer);

            // Probe subtree: recurse normally.
            let (probe, mut probe_stages) = self.plan_query_stages_internal(
                job_id,
                hash_join.right().clone(),
                config,
            )?;
            stages.append(&mut probe_stages);

            let null_aware = hash_join.null_aware;
            let new_join = execution_plan.replace_children(
                vec![broadcast_left, probe],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            // A null-aware join must keep the coalesce over its probe side, but
            // `EnsureRequirements` removes it if it reruns over this stage at a
            // boundary above. Close the stage at the join so it cannot.
            if null_aware {
                let writer = create_shuffle_writer_with_config(
                    job_id,
                    self.next_stage_id(),
                    new_join,
                    None,
                    config,
                )?;
                let reader = create_unresolved_shuffle(writer.as_ref());
                stages.push(writer);
                return Ok((reader, stages));
            }
            return Ok((new_join, stages));
        }

        let mut stages = vec![];
        let mut children = vec![];
        for child in execution_plan.children() {
            let (new_child, mut child_stages) =
                self.plan_query_stages_internal(job_id, child.clone(), config)?;
            children.push(new_child);
            stages.append(&mut child_stages);
        }

        // A nested-loop join tracks which build rows matched in memory shared by
        // its probe partitions, so a join type that emits build rows is only
        // correct in one task. Give its probe side a one-partition stage of its
        // own: an inline `CoalescePartitionsExec` would not hold, as
        // `EnsureRequirements` removes one the join does not require.
        if let Some(join) = execution_plan.downcast_ref::<NestedLoopJoinExec>()
            && !collect_left_broadcast_safe(*join.join_type())
            && children[1]
                .properties()
                .output_partitioning()
                .partition_count()
                > 1
        {
            let probe = Arc::new(CoalescePartitionsExec::new(children[1].clone()));
            let writer = create_shuffle_writer_with_config(
                job_id,
                self.next_stage_id(),
                probe,
                None,
                config,
            )?;
            children[1] = create_unresolved_shuffle(writer.as_ref());
            stages.push(writer);
            return Ok((
                replace_children_if_necessary(execution_plan, children)?,
                stages,
            ));
        }

        // UnionExec: a branch that cannot be restricted away needs its own
        // stage. Per-task restriction gives each branch of a union the
        // partitions that task owns and an empty slice to the rest, relying on
        // an unowned branch becoming 0-partition so `UnionExec`'s index
        // arithmetic routes past it.
        //
        // That fails when the branch's partition count does not come from
        // restrictable leaves — a `CoalescePartitionsExec` or non-preserving
        // `SortExec` reports one partition whatever its leaves do, and a
        // broadcast `ShuffleReaderExec` is deliberately never pruned. The
        // branch keeps reporting a partition and keeps producing all of its
        // data, so every task runs every branch: results come back inflated by
        // the branch count, or a task executes a branch whose scan was emptied
        // (#2184).
        //
        // Cutting a boundary beneath such a branch turns it into a
        // `ShuffleReaderExec`, which restricts to nothing cleanly, and leaves
        // the collapse in its own stage where it sees its whole input.
        if execution_plan.is::<UnionExec>() {
            for child in &mut children {
                if can_stay_inline(child) {
                    continue;
                }
                let writer = create_shuffle_writer_with_config(
                    job_id,
                    self.next_stage_id(),
                    child.clone(),
                    None,
                    config,
                )?;
                *child = create_unresolved_shuffle(writer.as_ref());
                stages.push(writer);
            }
            return Ok((
                replace_children_if_necessary(execution_plan, children)?,
                stages,
            ));
        }

        if let Some(_coalesce) = execution_plan.downcast_ref::<CoalescePartitionsExec>() {
            let input = children[0].clone();
            let input = self.optimizer_ensure_requirements.optimize(input, config)?;
            let shuffle_writer = create_shuffle_writer_with_config(
                job_id,
                self.next_stage_id(),
                input,
                None,
                config,
            )?;
            let unresolved_shuffle = create_unresolved_shuffle(shuffle_writer.as_ref());

            stages.push(shuffle_writer);
            Ok((
                replace_children_if_necessary(execution_plan, vec![unresolved_shuffle])?,
                stages,
            ))
        } else if let Some(_sort_preserving_merge) =
            execution_plan.downcast_ref::<SortPreservingMergeExec>()
        {
            let shuffle_writer = create_shuffle_writer_with_config(
                job_id,
                self.next_stage_id(),
                children[0].clone(),
                None,
                config,
            )?;
            let unresolved_shuffle = create_unresolved_shuffle(shuffle_writer.as_ref());
            stages.push(shuffle_writer);
            Ok((
                replace_children_if_necessary(execution_plan, vec![unresolved_shuffle])?,
                stages,
            ))
        } else if let Some(repart) = execution_plan.downcast_ref::<RepartitionExec>() {
            match repart.properties().output_partitioning() {
                // A shuffle cannot merge sorted inputs, so a sort-preserving
                // repartition cannot be planned as one.
                Partitioning::Range(_) if repart.preserve_order() => {
                    Err(BallistaError::NotImplemented(format!(
                        "cannot plan {} as a shuffle: it must preserve its input's order",
                        repart.partitioning()
                    )))
                }
                // Unlike round-robin, a range repartition decides which rows
                // each partition holds, so it cannot be dropped.
                Partitioning::Hash(_, _) | Partitioning::Range(_) => {
                    let input = children[0].clone();
                    let input =
                        self.optimizer_ensure_requirements.optimize(input, config)?;

                    let shuffle_writer = create_shuffle_writer_with_config(
                        job_id,
                        self.next_stage_id(),
                        input,
                        Some(repart.partitioning().to_owned().try_into()?),
                        config,
                    )?;
                    let unresolved_shuffle =
                        create_unresolved_shuffle(shuffle_writer.as_ref());

                    stages.push(shuffle_writer);
                    Ok((unresolved_shuffle, stages))
                }
                Partitioning::RoundRobinBatch(_)
                | Partitioning::UnknownPartitioning(_) => {
                    // remove any other repartition from the distributed plan
                    Ok((children[0].clone(), stages))
                }
            }
        } else if let Some(partition_id) =
            execution_plan.downcast_ref::<PartitionIdRepartitionExec>()
        {
            let input = children[0].clone();
            let input = self.optimizer_ensure_requirements.optimize(input, config)?;

            let shuffle_writer = create_shuffle_writer_with_config(
                job_id,
                self.next_stage_id(),
                input,
                Some(ShuffleRouting::PartitionId {
                    column: partition_id.partition_id_column(),
                    partition_count: partition_id.partition_count(),
                }),
                config,
            )?;
            let unresolved_shuffle = create_unresolved_shuffle(shuffle_writer.as_ref());

            stages.push(shuffle_writer);
            Ok((unresolved_shuffle, stages))
        } else {
            Ok((
                replace_children_if_necessary(execution_plan, children)?,
                stages,
            ))
        }
    }

    /// Generate a new stage ID
    fn next_stage_id(&mut self) -> usize {
        self.next_stage_id += 1;
        debug_assert!(!is_external_stage_id(self.next_stage_id));
        self.next_stage_id
    }

    /// Returns `Some(true/false)` when statistics can determine whether an
    /// input fits Ballista's broadcast byte limit, or `None` when its size is
    /// unknown. Falls back to a conservative row-width estimate when possible.
    fn broadcast_size_under_threshold(
        plan: &dyn ExecutionPlan,
        threshold: usize,
    ) -> Option<bool> {
        let Ok(stats) = StatisticsContext::new().compute(plan, &StatisticsArgs::new())
        else {
            debug!(
                "broadcast check: statistics computation returned error for {}",
                plan.name()
            );
            return None;
        };
        debug!(
            "broadcast check: {} total_byte_size={:?} num_rows={:?} threshold={}",
            plan.name(),
            stats.total_byte_size,
            stats.num_rows,
            threshold,
        );
        if let Some(bytes) = stats.total_byte_size.get_value()
            && *bytes != 0
        {
            Some(*bytes < threshold)
        } else if let Some(rows) = stats.num_rows.get_value()
            && *rows != 0
        {
            let schema = plan.schema();
            let bytes_per_row: usize = schema
                .fields()
                .iter()
                .map(|f| match f.data_type() {
                    DataType::Boolean => 1,
                    DataType::Int8 | DataType::UInt8 => 1,
                    DataType::Int16 | DataType::UInt16 => 2,
                    DataType::Int32 | DataType::UInt32 | DataType::Float32 => 4,
                    DataType::Int64 | DataType::UInt64 | DataType::Float64 => 8,
                    DataType::Date32 => 4,
                    DataType::Date64 => 8,
                    DataType::Decimal128(_, _) => 16,
                    DataType::Decimal256(_, _) => 32,
                    _ => 32, // conservative estimate for variable-length types
                })
                .sum();
            let estimated_bytes = *rows * bytes_per_row.max(8);
            debug!(
                "broadcast check: estimated {estimated_bytes} bytes ({rows} rows * {bytes_per_row} bytes/row from {} columns)",
                schema.fields().len(),
            );
            Some(estimated_bytes < threshold)
        } else {
            None
        }
    }

    /// Lowers a null-aware anti join to the only shape supported correctly by
    /// DataFusion's in-process hash join: collect the build side and coalesce
    /// the probe side so one task owns all shared null/visited state.
    fn lower_null_aware_join(
        hash_join: &HashJoinExec,
        threshold_bytes: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Unknown size is allowed because file scans commonly lose exact byte
        // statistics before this point. Known oversized inputs and an explicit
        // threshold of zero fail clearly instead of running an unsafe plan.
        if threshold_bytes == 0
            || matches!(
                Self::broadcast_size_under_threshold(
                    &**hash_join.left(),
                    threshold_bytes
                ),
                Some(false)
            )
        {
            return Err(BallistaError::General(format!(
                "Null-aware anti join requires single-task execution, but its build side does not fit ballista.optimizer.broadcast_join_threshold_bytes ({threshold_bytes} bytes)"
            )));
        }

        // Always keep an explicit coalesce. Some scans report one output
        // partition during planning but expand to multiple partitions when the
        // distributed stage is built.
        let right: Arc<dyn ExecutionPlan> = if hash_join
            .right()
            .downcast_ref::<CoalescePartitionsExec>()
            .is_some()
        {
            hash_join.right().clone()
        } else {
            Arc::new(CoalescePartitionsExec::new(hash_join.right().clone()))
        };

        hash_join
            .builder()
            .with_partition_mode(PartitionMode::CollectLeft)
            .with_new_children(vec![hash_join.left().clone(), right])?
            .build_exec()
            .map_err(Into::into)
    }

    /// Reconciles a join's partition mode with the Ballista broadcast
    /// threshold (`ballista.optimizer.broadcast_join_threshold_bytes`).
    ///
    /// - A `HashJoinExec(Partitioned)` whose smaller side fits under the
    ///   threshold is rewritten as a `HashJoinExec(CollectLeft)` (with a swap
    ///   if the small side was on the right) wrapped so the build subtree is a
    ///   single-partition input.
    /// - A `HashJoinExec(CollectLeft)` that DataFusion's `JoinSelection` chose
    ///   using its own session threshold is demoted back to `Partitioned` when
    ///   its join type is not broadcast-safe, or when the build side is not
    ///   under the Ballista threshold (including a threshold of `0`, which
    ///   disables broadcast joins). This makes the Ballista key authoritative
    ///   even when it is overridden at runtime below the DataFusion session
    ///   value. Null-aware anti joins are instead lowered to a single-task
    ///   `CollectLeft` join unless the build side is known to exceed the
    ///   Ballista threshold.
    ///
    /// Otherwise returns the input unchanged.
    fn maybe_promote_to_broadcast(
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let threshold_bytes = config
            .extensions
            .get::<BallistaConfig>()
            .map(|c| c.broadcast_join_threshold_bytes())
            .unwrap_or_else(|| {
                BallistaConfig::default().broadcast_join_threshold_bytes()
            });

        // DataFusion's own `JoinSelection` may have already stamped
        // `CollectLeft` on this join (it does so for any build side under
        // `datafusion.optimizer.hash_join_single_partition_threshold`, without
        // restricting by join type). A `CollectLeft` join replicates the build
        // side to every probe task.
        if let Some(hash_join) = plan.downcast_ref::<HashJoinExec>()
            && *hash_join.partition_mode() == PartitionMode::CollectLeft
        {
            // A null-aware anti join cannot run once per probe partition:
            // DataFusion's visited/null state is shared only within one process.
            // Collect the build side and coalesce the probe side so the join has
            // exactly one task. Reject a build side known to exceed the normal
            // broadcast threshold; an unsupported-plan error is safer than a
            // wrong answer.
            if hash_join.null_aware {
                return Self::lower_null_aware_join(hash_join, threshold_bytes);
            }
            // Broadcasting is only correct for probe-driven join types. If the
            // join type is not broadcast-safe, demote it back to a partitioned
            // (shuffle) join. Correctness guard, independent of the threshold.
            if !collect_left_broadcast_safe(*hash_join.join_type()) {
                debug!(
                    "broadcast check: demoting DataFusion-promoted CollectLeft join with unsafe join_type={:?} to Partitioned",
                    hash_join.join_type(),
                );
                return Self::demote_collect_left_to_partitioned(hash_join, config);
            }
            // Safe join type: honor the Ballista broadcast threshold. DataFusion
            // decided `CollectLeft` using its own session threshold, which can
            // exceed a user's runtime `broadcast_join_threshold_bytes` override.
            // If broadcasts are disabled (0) or the build (left) side is not
            // under the Ballista threshold, demote so the Ballista key is
            // authoritative in the static planner path too.
            if threshold_bytes == 0
                || !Self::broadcast_size_under_threshold(
                    &**hash_join.left(),
                    threshold_bytes,
                )
                .unwrap_or(false)
            {
                debug!(
                    "broadcast check: demoting CollectLeft join to Partitioned; build side not under Ballista threshold={threshold_bytes} (or broadcasts disabled)",
                );
                return Self::demote_collect_left_to_partitioned(hash_join, config);
            }
            return Ok(plan);
        }

        // An already-partitioned null-aware join is not changed by the copied
        // DataFusion optimizer rule. Lower it here, where Ballista can also
        // enforce single-task distributed execution.
        if let Some(hash_join) = plan.downcast_ref::<HashJoinExec>()
            && *hash_join.partition_mode() == PartitionMode::Partitioned
            && hash_join.null_aware
        {
            return Self::lower_null_aware_join(hash_join, threshold_bytes);
        }

        if threshold_bytes == 0 {
            debug!("broadcast check: threshold is 0, broadcast disabled");
            return Ok(plan);
        }

        // The candidate must already be a `HashJoinExec(Partitioned)`. A
        // `SortMergeJoinExec` is never a broadcast candidate.
        let Some(hash_join) = plan.downcast_ref::<HashJoinExec>() else {
            return Ok(plan);
        };
        debug!(
            "broadcast check: evaluating HashJoinExec mode={:?} join_type={:?} threshold={threshold_bytes}",
            hash_join.partition_mode(),
            hash_join.join_type(),
        );
        if *hash_join.partition_mode() != PartitionMode::Partitioned {
            return Ok(plan);
        }
        let left = hash_join.left();
        let right = hash_join.right();

        let left_under = Self::broadcast_size_under_threshold(&**left, threshold_bytes)
            .unwrap_or(false);
        let right_under = Self::broadcast_size_under_threshold(&**right, threshold_bytes)
            .unwrap_or(false);
        if !left_under && !right_under {
            debug!("broadcast check: neither side under threshold, skipping promotion");
            return Ok(plan);
        }

        // Determine swap: put the smaller side on the left (build).
        let swap = if left_under && right_under {
            should_swap_join_order(&**left, &**right)?
        } else {
            right_under
        };

        // A CollectLeft join broadcasts the build (left) side to every probe
        // task, which is only correct for join types that never emit rows on
        // behalf of the build side. The build side is the left input of the
        // resulting join, so check the join type after the swap is applied.
        let promoted_join_type = if swap {
            hash_join.join_type().swap()
        } else {
            *hash_join.join_type()
        };
        if !collect_left_broadcast_safe(promoted_join_type) {
            debug!(
                "broadcast check: join type {promoted_join_type:?} is not broadcast-safe, skipping promotion"
            );
            return Ok(plan);
        }

        debug!(
            "broadcast check: promoting to CollectLeft (left_under={left_under}, right_under={right_under}, swap={swap})"
        );

        let promoted: Arc<dyn ExecutionPlan> = if swap {
            if !hash_join.join_type().supports_swap() {
                debug!(
                    "broadcast check: join type {:?} does not support swap, skipping",
                    hash_join.join_type()
                );
                return Ok(plan);
            }
            hash_join.swap_inputs(PartitionMode::CollectLeft)?
        } else {
            Arc::new(
                hash_join
                    .builder()
                    .with_partition_mode(PartitionMode::CollectLeft)
                    .build()?,
            )
        };

        // `swap_inputs` may wrap the join in a `ProjectionExec` to restore the
        // original column order. Locate the `HashJoinExec` (bare or under that
        // projection) so the build side can be coalesced, then re-wrap if needed.
        let (join_node, projection): (
            Arc<dyn ExecutionPlan>,
            Option<Arc<dyn ExecutionPlan>>,
        ) = if promoted.downcast_ref::<HashJoinExec>().is_some() {
            (promoted.clone(), None)
        } else if let Some(proj) = promoted.downcast_ref::<ProjectionExec>() {
            (proj.input().clone(), Some(promoted.clone()))
        } else {
            debug!("broadcast check: unexpected promoted plan shape, skipping");
            return Ok(plan);
        };

        let promoted_join = join_node
            .downcast_ref::<HashJoinExec>()
            .expect("promoted join node must be a HashJoinExec");
        let new_left: Arc<dyn ExecutionPlan> = if promoted_join
            .left()
            .properties()
            .output_partitioning()
            .partition_count()
            > 1
        {
            Arc::new(CoalescePartitionsExec::new(promoted_join.left().clone()))
        } else {
            promoted_join.left().clone()
        };
        let new_right = promoted_join.right().clone();
        let rebuilt_join =
            replace_children_if_necessary(join_node, vec![new_left, new_right])?;

        // Re-wrap in the projection if `swap_inputs` added one. The recursive
        // lowering descends into the projection and broadcasts the build side of
        // the inner `HashJoinExec(CollectLeft)`.
        match projection {
            Some(proj) => Ok(replace_children_if_necessary(proj, vec![rebuilt_join])?),
            None => Ok(rebuilt_join),
        }
    }

    /// Rewrites a `HashJoinExec(CollectLeft)` as an equivalent
    /// `HashJoinExec(Partitioned)`, hash-partitioning both inputs on the join
    /// keys so the join is executed as a shuffle join rather than by
    /// broadcasting the build side. Used to undo an unsafe `CollectLeft`
    /// promotion that DataFusion's `JoinSelection` applied before the
    /// distributed planner ran.
    fn demote_collect_left_to_partitioned(
        hash_join: &HashJoinExec,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let partitions = config.execution.target_partitions;
        let left_keys: Vec<_> =
            hash_join.on().iter().map(|(l, _)| Arc::clone(l)).collect();
        let right_keys: Vec<_> =
            hash_join.on().iter().map(|(_, r)| Arc::clone(r)).collect();
        let new_left: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            hash_join.left().clone(),
            Partitioning::Hash(left_keys, partitions),
        )?);
        let new_right: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            hash_join.right().clone(),
            Partitioning::Hash(right_keys, partitions),
        )?);
        Ok(hash_join
            .builder()
            .with_partition_mode(PartitionMode::Partitioned)
            .with_new_children(vec![new_left, new_right])?
            .build_exec()?)
    }
}

/// Whether a union branch can be left in the union's own stage.
///
/// A branch already sitting behind a stage boundary needs nothing more, and
/// neither does one that per-task restriction can cut to whatever share of it
/// a task runs ([`branch_splits`]). That question is put to the real rewriter
/// rather than to a list of operators, so it stays correct as the rewriter's
/// handling of collapses, broadcast readers and leaf types evolves.
///
/// The rewriter is asked without the scheduler's resolver, so a branch over a
/// leaf of several partitions that only a resolver can restrict, such as a
/// scan over a source of your own, gets a stage of its own. So does a node
/// over a shuffle of several partitions, which the planner sees before it is
/// resolved. A branch over a one-partition leaf stays inline: only the task
/// that owns its partition runs it, whole.
fn can_stay_inline(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<UnresolvedShuffleExec>() {
        return true;
    }
    !holds_a_broadcast(plan) && branch_splits(plan)
}

/// Whether `plan` contains a broadcast input or a `CollectLeft` join.
///
/// Asking the rewriter alone is not enough here. A `CollectLeft` join's build
/// and probe sides can still be swapped after stage planning — `JoinSelection`
/// runs on the resolved stage plan (see `ExecutionStage`) — and the two orders
/// restrict differently: the build side is read in full (it must see its whole
/// input), while a broadcast input is never pruned at all. So a branch that
/// looks restrictable now can stop being restrictable by the time the task is
/// built, which is exactly the case that left TPC-DS q5's catalog branch
/// running in every task.
///
/// Treat any such branch as needing its own stage. The cost is one extra
/// stage; the alternative is a silently inflated result.
fn holds_a_broadcast(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let here = plan
        .downcast_ref::<UnresolvedShuffleExec>()
        .is_some_and(|u| u.broadcast)
        || plan
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|j| *j.partition_mode() == PartitionMode::CollectLeft);
    here || plan.children().iter().any(|c| holds_a_broadcast(c))
}

fn create_unresolved_shuffle(
    shuffle_writer: &dyn ShuffleWriter,
) -> Arc<UnresolvedShuffleExec> {
    let unresolved = UnresolvedShuffleExec::new(
        shuffle_writer.stage_id(),
        shuffle_writer.schema(),
        shuffle_writer.properties().output_partitioning().clone(),
    );
    // A passthrough writer preserves its input's ordering; a repartitioning
    // writer re-buckets rows and does not. The writer's own properties already
    // encode which case applies, so only carry the ordering through when the
    // writer leaves the input partitioning alone.
    let ordering = if shuffle_writer.shuffle_output_partitioning().is_none() {
        shuffle_writer.properties().output_ordering().cloned()
    } else {
        None
    };
    Arc::new(unresolved.with_output_ordering(ordering))
}

/// Returns all unresolved shuffle nodes in the execution plan.
///
/// Used to identify which input stages a plan depends on.
pub fn find_unresolved_shuffles(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<UnresolvedShuffleExec>> {
    if let Some(unresolved_shuffle) = plan.downcast_ref::<UnresolvedShuffleExec>() {
        Ok(vec![unresolved_shuffle.clone()])
    } else {
        Ok(plan
            .children()
            .into_iter()
            .map(find_unresolved_shuffles)
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect())
    }
}

/// Replaces [`UnresolvedShuffleExec`] nodes with [`ShuffleReaderExec`] nodes.
///
/// Called after input stages complete to connect stages with their actual partition locations.
pub fn remove_unresolved_shuffles(
    stage: Arc<dyn ExecutionPlan>,
    partition_locations: &HashMap<usize, HashMap<usize, Vec<PartitionLocation>>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut new_children: Vec<Arc<dyn ExecutionPlan>> = vec![];
    for child in stage.children() {
        if let Some(unresolved_shuffle) = child.downcast_ref::<UnresolvedShuffleExec>() {
            let p = partition_locations
                .get(&unresolved_shuffle.stage_id)
                .ok_or_else(|| {
                    BallistaError::General(
                        "Missing partition location. Could not remove unresolved shuffles"
                            .to_owned(),
                    )
                })?
                .clone();

            if unresolved_shuffle.broadcast {
                let mut all_locations = vec![];
                for i in 0..unresolved_shuffle.upstream_partition_count {
                    if let Some(locs) = p.get(&i) {
                        all_locations.extend(locs.iter().cloned());
                    }
                }
                new_children.push(Arc::new(ShuffleReaderExec::try_new_broadcast(
                    unresolved_shuffle.stage_id,
                    all_locations,
                    unresolved_shuffle.schema().clone(),
                    unresolved_shuffle.upstream_partition_count,
                )?));
            } else {
                let mut relevant_locations = vec![];
                for i in 0..unresolved_shuffle.output_partition_count {
                    if let Some(x) = p.get(&i) {
                        relevant_locations.push(x.to_owned());
                    } else {
                        relevant_locations.push(vec![]);
                    }
                }
                let ordering = unresolved_shuffle.properties().output_ordering().cloned();
                if ordering.is_some() && relevant_locations.iter().any(|l| l.len() > 1) {
                    return Err(BallistaError::Internal(format!(
                        "input stage {} was planned with an output ordering, but a \
                         partition now has several locations; refusing to run an \
                         unsorted read under a sorted plan",
                        unresolved_shuffle.stage_id
                    )));
                }
                new_children.push(Arc::new(
                    ShuffleReaderExec::try_new(
                        unresolved_shuffle.stage_id,
                        relevant_locations,
                        unresolved_shuffle.schema().clone(),
                        unresolved_shuffle
                            .properties()
                            .output_partitioning()
                            .clone(),
                    )?
                    .with_output_ordering(ordering),
                ));
            }
        } else {
            new_children.push(remove_unresolved_shuffles(
                child.clone(),
                partition_locations,
            )?);
        }
    }
    Ok(replace_children_if_necessary(stage, new_children)?)
}

/// Rollback the ShuffleReaderExec to UnresolvedShuffleExec.
/// Used when the input stages are finished but some partitions are missing due to executor lost.
/// The entire stage need to be rolled back and rescheduled.
///
/// `RangeShuffleReaderExec` rolls back to a plain `UnresolvedShuffleExec` — its
/// range-ness is a derived property of the child's declared ordering at plan
/// time, not intrinsic reader metadata. Re-planning walks the adapter, which
/// re-detects the ordering and plants a fresh `RangeShuffleReaderExec`.
pub fn rollback_resolved_shuffles(
    stage: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut new_children: Vec<Arc<dyn ExecutionPlan>> = vec![];
    for child in stage.children() {
        if let Some(shuffle_reader) = child.downcast_ref::<ShuffleReaderExec>() {
            let stage_id = shuffle_reader.stage_id;
            let unresolved = if shuffle_reader.broadcast {
                Arc::new(UnresolvedShuffleExec::new_broadcast(
                    stage_id,
                    shuffle_reader.schema(),
                    shuffle_reader.upstream_partition_count,
                ))
            } else {
                Arc::new(
                    UnresolvedShuffleExec::new(
                        stage_id,
                        shuffle_reader.schema(),
                        shuffle_reader.properties().partitioning.clone(),
                    )
                    // Carry the ordering back so a later re-resolution keeps it.
                    .with_output_ordering(
                        shuffle_reader.properties().output_ordering().cloned(),
                    ),
                )
            };
            new_children.push(unresolved);
        } else if let Some(range_reader) = child.downcast_ref::<RangeShuffleReaderExec>()
        {
            let unresolved = Arc::new(UnresolvedShuffleExec::new(
                range_reader.stage_id,
                range_reader.schema(),
                range_reader.properties().partitioning.clone(),
            ));
            new_children.push(unresolved);
        } else {
            new_children.push(rollback_resolved_shuffles(child.clone())?);
        }
    }
    Ok(replace_children_if_necessary(stage, new_children)?)
}

pub(crate) fn create_shuffle_writer_with_config(
    job_id: &JobId,
    stage_id: usize,
    plan: Arc<dyn ExecutionPlan>,
    routing: Option<ShuffleRouting>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ShuffleWriter>> {
    // Sort-based shuffle is the only shuffle writer for repartition stages,
    // however they route rows. Its tuning values still come from the session
    // config.
    let ballista_config = config
        .extensions
        .get::<BallistaConfig>()
        .cloned()
        .unwrap_or_default();

    match routing {
        Some(routing) => {
            let sort_config = SortShuffleConfig::new(
                true,
                ballista_config.shuffle_sort_based_batch_size(),
            )
            .with_memory_limit_per_task_bytes(
                ballista_config.shuffle_sort_based_memory_limit_per_task_bytes(),
            );

            Ok(Arc::new(SortShuffleWriterExec::try_new_with_routing(
                job_id.to_owned(),
                stage_id,
                plan,
                "".to_owned(),
                routing,
                sort_config,
            )?))
        }
        // Stages that don't repartition write their input partitioning
        // through: one file per output partition.
        None => Ok(Arc::new(ShuffleWriterExec::try_new(
            job_id.to_owned(),
            stage_id,
            plan,
            "".to_owned(),
        )?)),
    }
}

#[cfg(test)]
mod range_shuffle_tests;

#[cfg(test)]
mod test {
    use super::{
        can_stay_inline, create_shuffle_writer_with_config, create_unresolved_shuffle,
        holds_a_broadcast,
    };
    use crate::planner::{DefaultDistributedPlanner, DistributedPlanner};
    use crate::test_utils::payload::PayloadExec;
    use crate::test_utils::{datafusion_test_context, scan_with_file_groups};
    use ballista_core::assert_plan;
    use ballista_core::error::BallistaError;
    use ballista_core::execution_plans::sort_shuffle::ShuffleRouting;
    use ballista_core::execution_plans::{
        PartitionIdRepartitionExec, ShuffleWriter, SortShuffleWriterExec,
        UnresolvedShuffleExec,
    };
    use ballista_core::serde::BallistaCodec;
    use datafusion::arrow::compute::SortOptions;

    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;

    use datafusion::physical_plan::filter::FilterExec;

    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::windows::BoundedWindowAggExec;
    use datafusion::physical_plan::{ExecutionPlan, displayable};
    use datafusion::physical_plan::{InputOrderMode, Partitioning};
    use datafusion_proto::physical_plan::AsExecutionPlan;
    use datafusion_proto::protobuf::LogicalPlanNode;
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use std::sync::Arc;
    use uuid::Uuid;

    /// A plain scan branch restricts away cleanly, so it can stay inline in
    /// the union's stage and needs no extra shuffle.
    #[test]
    fn plain_union_branch_stays_inline() {
        assert!(can_stay_inline(&scan_with_file_groups(4)));
    }

    /// A branch over an unknown leaf of several partitions gets a stage of its
    /// own even when the leaf sits below another node, since restricting the
    /// node restricts the leaf too.
    #[test]
    fn multi_partition_unknown_leaf_below_a_node_needs_its_own_stage() {
        let branch = project_leading_columns(PayloadExec::leaf(&["p0", "p1"]), 1);
        assert!(!can_stay_inline(&branch));
    }

    /// A node over a shuffle, such as the final aggregate of a union of
    /// aggregates, gets a stage of its own: the planner sees the shuffle before
    /// it is resolved, when nothing can restrict it to part of its partitions.
    /// Over a one-partition shuffle it stays inline, since the task that owns
    /// the partition reads the shuffle whole.
    #[test]
    fn node_over_an_unresolved_shuffle_stays_inline_only_over_one_partition() {
        let over_shuffle = |partitions| {
            let reader: Arc<dyn ExecutionPlan> = Arc::new(UnresolvedShuffleExec::new(
                1,
                scan_with_file_groups(1).schema(),
                Partitioning::UnknownPartitioning(partitions),
            ));
            project_leading_columns(reader, 1)
        };
        assert_eq!(
            [4, 1].map(|partitions| can_stay_inline(&over_shuffle(partitions))),
            [false, true]
        );
    }

    /// Plans `plan` into query stages with the default options.
    fn stages_of(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<Arc<dyn ShuffleWriter>>, BallistaError> {
        DefaultDistributedPlanner::new().plan_query_stages(
            &"job".into(),
            plan,
            &datafusion::config::ConfigOptions::default(),
        )
    }

    /// A pass-through writer hands its sorted input straight to the next stage,
    /// so the unresolved shuffle must advertise that ordering or the next stage
    /// re-sorts rows the writer already wrote sorted. A repartitioning writer
    /// re-buckets rows and must not claim it.
    #[test]
    fn unresolved_shuffle_carries_passthrough_ordering_only() -> Result<(), BallistaError>
    {
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};

        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        ))])
        .unwrap();
        let sorted: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ordering.clone(), scan_with_file_groups(2))
                .with_preserve_partitioning(true),
        );
        let config = datafusion::config::ConfigOptions::default();

        let passthrough = create_shuffle_writer_with_config(
            &"job".into(),
            1,
            sorted.clone(),
            None,
            &config,
        )?;
        let unresolved = create_unresolved_shuffle(passthrough.as_ref());
        assert_eq!(
            unresolved.properties().output_ordering(),
            Some(&ordering),
            "a pass-through stage must keep its sorted input's ordering"
        );

        let repartitioned = create_shuffle_writer_with_config(
            &"job".into(),
            1,
            sorted,
            Some(ShuffleRouting::Hash {
                exprs: vec![Arc::new(Column::new("a", 0))],
                partition_count: 2,
            }),
            &config,
        )?;
        let unresolved = create_unresolved_shuffle(repartitioned.as_ref());
        assert_eq!(
            unresolved.properties().output_ordering(),
            None,
            "a repartitioning stage must not claim its input's ordering"
        );
        Ok(())
    }

    /// True when a `SortExec` sits directly on an `UnresolvedShuffleExec`
    /// somewhere in `plan`, i.e. a stage re-sorts data its input already sorted.
    fn sort_directly_over_unresolved_shuffle(plan: &dyn ExecutionPlan) -> bool {
        plan.children().iter().any(|child| {
            (plan.is::<SortExec>() && child.is::<UnresolvedShuffleExec>())
                || sort_directly_over_unresolved_shuffle(child.as_ref())
        })
    }

    fn contains_merge(plan: &dyn ExecutionPlan) -> bool {
        plan.is::<SortPreservingMergeExec>()
            || plan
                .children()
                .iter()
                .any(|child| contains_merge(child.as_ref()))
    }

    /// A window over a pass-through shuffle needs its input in order. The
    /// shuffle's ordering already provides it, so the consuming stage must
    /// not add a `SortExec` above the read.
    #[tokio::test]
    async fn window_over_pass_through_shuffle_is_not_resorted()
    -> Result<(), BallistaError> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::config::ConfigOptions;
        use datafusion::datasource::MemTable;
        use datafusion::prelude::{SessionConfig, SessionContext};

        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
        ]));
        let batch = |g: Vec<i64>, a: Vec<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(g)), Arc::new(Int64Array::from(a))],
            )
            .map_err(|e| BallistaError::General(e.to_string()))
        };
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(4)
                .with_round_robin_repartition(false),
        );
        let table = MemTable::try_new(
            schema.clone(),
            vec![
                vec![batch(vec![1, 2], vec![5, 3])?],
                vec![batch(vec![1, 3], vec![9, 1])?],
            ],
        )?;
        ctx.register_table("t", Arc::new(table))?;

        let sql = "select g, sum(rn) from \
                   (select g, row_number() over (order by a) rn from t) group by g";
        let stages = stages_for_sql(&ctx, &ConfigOptions::default(), sql).await?;

        assert!(
            stages.iter().any(|stage| contains_merge(stage.as_ref())),
            "the window's merge must still be planned"
        );

        for stage in &stages {
            assert!(
                !sort_directly_over_unresolved_shuffle(stage.as_ref()),
                "stage {} re-sorts a pass-through shuffle that is already ordered",
                stage.stage_id()
            );
        }
        Ok(())
    }

    /// A union branch over an unknown leaf of several partitions gets a stage
    /// of its own rather than leave a task of the union's stage owning part of
    /// it. The union's stage reads it through a shuffle, which a task can cut
    /// to any share.
    #[test]
    fn union_over_a_multi_partition_unknown_leaf_gives_it_a_stage_of_its_own()
    -> Result<(), BallistaError> {
        let union = UnionExec::try_new(vec![
            scan_with_file_groups(3),
            PayloadExec::leaf(&["p0", "p1"]),
        ])?;
        let stages = stages_of(union)?;

        assert_eq!(stages.len(), 2);
        assert_plan!(stages[0].as_ref(), @r#"
        ShuffleWriterExec: partitioning: UnknownPartitioning(2)
          PayloadExec: payloads=["p0", "p1"]
        "#);
        assert_plan!(stages[1].as_ref(), @"
        ShuffleWriterExec: partitioning: UnknownPartitioning(5)
          UnionExec
            DataSourceExec: file_groups={3 groups: [[file0.parquet], [file1.parquet], [file2.parquet]]}, projection=[a], file_type=parquet
            UnresolvedShuffleExec: stage=1, partitioning: UnknownPartitioning(2)
        ");
        Ok(())
    }

    /// A union branch over a one-partition unknown leaf stays in the union's
    /// stage: only the task that owns its partition runs it.
    #[test]
    fn union_over_a_one_partition_unknown_leaf_keeps_it_in_the_unions_stage()
    -> Result<(), BallistaError> {
        let union = UnionExec::try_new(vec![
            scan_with_file_groups(3),
            PayloadExec::leaf(&["p0"]),
        ])?;
        let stages = stages_of(union)?;

        assert_eq!(stages.len(), 1);
        assert_plan!(stages[0].as_ref(), @r#"
        ShuffleWriterExec: partitioning: UnknownPartitioning(4)
          UnionExec
            DataSourceExec: file_groups={3 groups: [[file0.parquet], [file1.parquet], [file2.parquet]]}, projection=[a], file_type=parquet
            PayloadExec: payloads=["p0"]
        "#);
        Ok(())
    }

    /// A branch already sitting behind a stage boundary needs nothing more.
    #[test]
    fn branch_behind_a_stage_boundary_stays_inline() {
        let schema = scan_with_file_groups(1).schema();
        let reader: Arc<dyn ExecutionPlan> = Arc::new(UnresolvedShuffleExec::new(
            1,
            schema,
            Partitioning::UnknownPartitioning(4),
        ));
        assert!(can_stay_inline(&reader));
    }

    /// A branch that collapses internally reports one partition whatever its
    /// leaves do, so restriction cannot empty it and it needs its own stage.
    #[test]
    fn collapsing_union_branch_needs_its_own_stage() {
        let branch: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(scan_with_file_groups(4)));
        assert_eq!(
            branch.properties().output_partitioning().partition_count(),
            1
        );
        assert!(
            !can_stay_inline(&branch),
            "a collapsing branch cannot be restricted away"
        );
    }

    /// The broadcast guard looks through the whole branch, not just its root:
    /// a `CollectLeft` join's sides can be swapped after stage planning, and
    /// the two orders restrict differently, so any branch holding one is
    /// treated as needing its own stage.
    #[test]
    fn broadcast_is_detected_anywhere_in_a_branch() {
        let plain = scan_with_file_groups(4);
        assert!(
            !holds_a_broadcast(&plain),
            "a plain scan holds no broadcast"
        );

        let broadcast: Arc<dyn ExecutionPlan> =
            Arc::new(UnresolvedShuffleExec::new_broadcast(1, plain.schema(), 4));
        assert!(holds_a_broadcast(&broadcast));

        // Buried a level down, which is where it actually shows up.
        let buried: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(broadcast));
        assert!(
            holds_a_broadcast(&buried),
            "the guard must search the branch, not just its root"
        );
    }

    macro_rules! downcast_exec {
        ($exec: expr, $ty: ty) => {
            ($exec.as_ref() as &dyn ExecutionPlan)
                .downcast_ref::<$ty>()
                .expect(&format!(
                    "Downcast to {} failed. Got {:?}",
                    stringify!($ty),
                    $exec
                ))
        };
    }

    #[tokio::test]
    async fn distributed_aggregate_plan() -> Result<(), BallistaError> {
        let ctx = datafusion_test_context("testdata").await?;
        let session_state = ctx.state();

        // simplified form of TPC-H query 1
        let df = ctx
            .sql(
                "select l_returnflag, sum(l_extendedprice * 1) as sum_disc_price
            from lineitem
            group by l_returnflag
            order by l_returnflag",
            )
            .await?;

        let plan = df.into_optimized_plan()?;
        let plan = session_state.optimize(&plan)?;
        let plan = session_state.create_physical_plan(&plan).await?;

        let mut planner = DefaultDistributedPlanner::new();
        let job_uuid = Uuid::new_v4();
        let stages = planner.plan_query_stages(
            &job_uuid.to_string().into(),
            plan,
            ctx.state().config().options(),
        )?;
        for (i, stage) in stages.iter().enumerate() {
            println!("Stage {i}:\n{}", displayable(stage.as_ref()).indent(false));
        }

        /* Expected result:

        ShuffleWriterExec: partitioning: Hash([l_returnflag@0], 2)
          AggregateExec: mode=Partial, gby=[l_returnflag@1 as l_returnflag], aggr=[sum(lineitem.l_extendedprice * Int64(1))]
            DataSourceExec: file_groups={2 groups: [[ballista/scheduler/testdata/lineitem/partition0.tbl], [ballista/scheduler/testdata/lineitem/partition1.tbl]]}, projection=[l_extendedprice, l_returnflag], file_type=csv, has_header=false

        ShuffleWriterExec: partitioning: Hash([l_returnflag@0], 2)
          SortExec: expr=[l_returnflag@0 ASC NULLS LAST], preserve_partitioning=[true]
            ProjectionExec: expr=[l_returnflag@0 as l_returnflag, sum(lineitem.l_extendedprice * Int64(1))@1 as sum_disc_price]
              AggregateExec: mode=FinalPartitioned, gby=[l_returnflag@0 as l_returnflag], aggr=[sum(lineitem.l_extendedprice * Int64(1))]
                UnresolvedShuffleExec: stage=1, partitioning: Hash([l_returnflag@0], 2)

        ShuffleWriterExec: partitioning: UnknownPartitioning(1)
          SortPreservingMergeExec: [l_returnflag@0 ASC NULLS LAST]
            UnresolvedShuffleExec: stage=2, partitioning: Hash([l_returnflag@0], 2)
        */

        assert_eq!(3, stages.len());

        // verify stage 0
        let stage0 = stages[0].children()[0].clone();
        let partial_hash = downcast_exec!(stage0, AggregateExec);
        assert!(*partial_hash.mode() == AggregateMode::Partial);

        // verify stage 1
        let stage1 = stages[1].children()[0].clone();
        let projection = downcast_exec!(stage1, ProjectionExec);
        let sort = projection.children()[0].clone();
        let sort = downcast_exec!(sort, SortExec);
        let final_hash = sort.children()[0].clone();
        let final_hash = downcast_exec!(final_hash, AggregateExec);
        assert!(*final_hash.mode() == AggregateMode::FinalPartitioned);
        let unresolved_shuffle = final_hash.children()[0].clone();
        let unresolved_shuffle =
            downcast_exec!(unresolved_shuffle, UnresolvedShuffleExec);
        assert_eq!(unresolved_shuffle.stage_id, 1);
        assert_eq!(unresolved_shuffle.output_partition_count, 2);
        assert_eq!(
            unresolved_shuffle.properties().partitioning,
            Partitioning::Hash(vec![Arc::new(Column::new("l_returnflag", 0))], 2)
        );

        // verify stage 2
        let stage2 = stages[2].children()[0].clone();
        let merge = downcast_exec!(stage2, SortPreservingMergeExec);
        let unresolved_shuffle = merge.children()[0].clone();
        let unresolved_shuffle =
            downcast_exec!(unresolved_shuffle, UnresolvedShuffleExec);
        assert_eq!(unresolved_shuffle.stage_id, 2);
        assert_eq!(unresolved_shuffle.output_partition_count, 2);
        assert_eq!(
            unresolved_shuffle.properties().partitioning,
            Partitioning::Hash(vec![Arc::new(Column::new("l_returnflag", 0))], 2)
        );

        Ok(())
    }

    #[tokio::test]
    async fn distributed_join_plan() -> Result<(), BallistaError> {
        let ctx = datafusion_test_context("testdata").await?;
        let session_state = ctx.state();

        // CSV files have no byte stats, so broadcast promotion never fires
        // even with the default threshold — no opt-out needed.
        let options = ctx.state().config().options().clone();

        // simplified form of TPC-H query 12
        let df = ctx
            .sql(
                "select
    l_shipmode,
    sum(case
            when o_orderpriority = '1-URGENT'
                or o_orderpriority = '2-HIGH'
                then 1
            else 0
        end) as high_line_count,
    sum(case
            when o_orderpriority <> '1-URGENT'
                and o_orderpriority <> '2-HIGH'
                then 1
            else 0
        end) as low_line_count
from
    lineitem
        join
    orders
    on
            l_orderkey = o_orderkey
where
        l_shipmode in ('MAIL', 'SHIP')
  and l_commitdate < l_receiptdate
  and l_shipdate < l_commitdate
  and l_receiptdate >= date '1994-01-01'
  and l_receiptdate < date '1995-01-01'
group by
    l_shipmode
order by
    l_shipmode;
",
            )
            .await?;

        let plan = df.into_optimized_plan()?;
        let plan = session_state.optimize(&plan)?;
        let plan = session_state.create_physical_plan(&plan).await?;

        let mut planner = DefaultDistributedPlanner::new();
        let job_uuid = Uuid::new_v4();
        let stages =
            planner.plan_query_stages(&job_uuid.to_string().into(), plan, &options)?;
        for (i, stage) in stages.iter().enumerate() {
            println!("Stage {i}:\n{}", displayable(stage.as_ref()).indent(false));
        }

        /* Expected result:

        ShuffleWriterExec: partitioning: Hash([l_orderkey@0], 2)
          FilterExec: (l_shipmode@4 = MAIL OR l_shipmode@4 = SHIP) AND l_receiptdate@3 > l_commitdate@2 AND l_shipdate@1 < l_commitdate@2 AND l_receiptdate@3 >= 1994-01-01 AND l_receiptdate@3 < 1995-01-01, projection=[l_orderkey@0, l_shipmode@4]
            DataSourceExec: file_groups={2 groups: [[ballista/scheduler/testdata/lineitem/partition0.tbl], [ballista/scheduler/testdata/lineitem/partition1.tbl]]}, projection=[l_orderkey, l_shipdate, l_commitdate, l_receiptdate, l_shipmode], file_type=csv, has_header=false

        ShuffleWriterExec: partitioning: Hash([o_orderkey@0], 2)
          DataSourceExec: file_groups={1 group: [[ballista/scheduler/testdata/orders/orders.tbl]]}, projection=[o_orderkey, o_orderpriority], file_type=csv, has_header=false

        ShuffleWriterExec: partitioning: Hash([l_shipmode@0], 2)
          AggregateExec: mode=Partial, gby=[l_shipmode@0 as l_shipmode], aggr=[sum(CASE WHEN orders.o_orderpriority = Utf8("1-URGENT") OR orders.o_orderpriority = Utf8("2-HIGH") THEN Int64(1) ELSE Int64(0) END), sum(CASE WHEN orders.o_orderpriority != Utf8("1-URGENT") AND orders.o_orderpriority != Utf8("2-HIGH") THEN Int64(1) ELSE Int64(0) END)]
            HashJoinExec: mode=Partitioned, join_type=Inner, on=[(l_orderkey@0, o_orderkey@0)], projection=[l_shipmode@1, o_orderpriority@3]
              UnresolvedShuffleExec: stage=1, partitioning: Hash([l_orderkey@0], 2)
              UnresolvedShuffleExec: stage=2, partitioning: Hash([o_orderkey@0], 2)

        ShuffleWriterExec: partitioning: Hash([l_shipmode@0], 2)
          SortExec: expr=[l_shipmode@0 ASC NULLS LAST], preserve_partitioning=[true]
            ProjectionExec: expr=[l_shipmode@0 as l_shipmode, sum(CASE WHEN orders.o_orderpriority = Utf8("1-URGENT") OR orders.o_orderpriority = Utf8("2-HIGH") THEN Int64(1) ELSE Int64(0) END)@1 as high_line_count, sum(CASE WHEN orders.o_orderpriority != Utf8("1-URGENT") AND orders.o_orderpriority != Utf8("2-HIGH") THEN Int64(1) ELSE Int64(0) END)@2 as low_line_count]
            AggregateExec: mode=FinalPartitioned, gby=[l_shipmode@0 as l_shipmode], aggr=[sum(CASE WHEN orders.o_orderpriority = Utf8("1-URGENT") OR orders.o_orderpriority = Utf8("2-HIGH") THEN Int64(1) ELSE Int64(0) END), sum(CASE WHEN orders.o_orderpriority != Utf8("1-URGENT") AND orders.o_orderpriority != Utf8("2-HIGH") THEN Int64(1) ELSE Int64(0) END)]
              UnresolvedShuffleExec: stage=3, partitioning: Hash([l_shipmode@0], 2)

        ShuffleWriterExec: partitioning: UnknownPartitioning(1)
          SortPreservingMergeExec: [l_shipmode@0 ASC NULLS LAST]
            UnresolvedShuffleExec: stage=4, partitioning: Hash([l_shipmode@0], 2)
        */

        assert_eq!(5, stages.len());

        // verify partitioning for each stage

        // csv "lineitem" (2 files)
        assert_eq!(
            2,
            stages[0].children()[0]
                .properties()
                .output_partitioning()
                .partition_count()
        );
        assert_eq!(
            2,
            stages[0]
                .shuffle_output_partitioning()
                .expect("stage 0")
                .partition_count()
        );

        // csv "orders" (1 file)
        assert_eq!(
            1,
            stages[1].children()[0]
                .properties()
                .output_partitioning()
                .partition_count()
        );
        assert_eq!(
            2,
            stages[1]
                .shuffle_output_partitioning()
                .expect("stage 1")
                .partition_count()
        );

        // join and partial hash aggregate
        let input = stages[2].children()[0].clone();
        assert_eq!(
            2,
            input.properties().output_partitioning().partition_count()
        );
        assert_eq!(
            2,
            stages[2]
                .shuffle_output_partitioning()
                .expect("stage 2")
                .partition_count()
        );

        let hash_agg = downcast_exec!(input, AggregateExec);

        let join = hash_agg.children()[0].clone();
        let join = downcast_exec!(join, HashJoinExec);
        assert!(join.contains_projection());

        let join_input_1 = join.children()[0].clone();
        let unresolved_shuffle_reader_1 =
            downcast_exec!(join_input_1, UnresolvedShuffleExec);
        assert_eq!(unresolved_shuffle_reader_1.output_partition_count, 2);
        assert_eq!(
            unresolved_shuffle_reader_1.properties().partitioning,
            Partitioning::Hash(vec![Arc::new(Column::new("l_orderkey", 0))], 2)
        );

        let join_input_2 = join.children()[1].clone();
        let unresolved_shuffle_reader_2 =
            downcast_exec!(join_input_2, UnresolvedShuffleExec);
        assert_eq!(unresolved_shuffle_reader_2.output_partition_count, 2);
        assert_eq!(
            unresolved_shuffle_reader_2.properties().partitioning,
            Partitioning::Hash(vec![Arc::new(Column::new("o_orderkey", 0))], 2)
        );

        // final partitioned hash aggregate
        assert_eq!(
            2,
            stages[3].children()[0]
                .properties()
                .output_partitioning()
                .partition_count()
        );
        assert!(stages[3].shuffle_output_partitioning().is_none());

        // coalesce partitions and sort
        assert_eq!(
            1,
            stages[4].children()[0]
                .properties()
                .output_partitioning()
                .partition_count()
        );
        assert!(stages[4].shuffle_output_partitioning().is_none());

        Ok(())
    }

    #[test]
    fn null_aware_collect_left_join_coalesces_probe_to_one_partition() {
        use datafusion::{
            arrow::datatypes::{DataType, Field, Schema},
            common::{
                ColumnStatistics, JoinType, NullEquality, Statistics, stats::Precision,
            },
            physical_plan::{
                Partitioning, coalesce_partitions::CoalescePartitionsExec,
                joins::PartitionMode, repartition::RepartitionExec,
                test::exec::StatisticsExec,
            },
        };

        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let stats = Statistics {
            num_rows: Precision::Exact(20),
            total_byte_size: Precision::Exact(80),
            column_statistics: vec![ColumnStatistics::new_unknown()],
        };
        let left = Arc::new(StatisticsExec::new(stats.clone(), schema.as_ref().clone()))
            as Arc<dyn ExecutionPlan>;
        let right = Arc::new(
            RepartitionExec::try_new(
                Arc::new(StatisticsExec::new(stats, schema.as_ref().clone())),
                Partitioning::RoundRobinBatch(4),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        let plan = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(
                    Arc::new(Column::new("key", 0)) as _,
                    Arc::new(Column::new("key", 0)) as _,
                )],
                None,
                &JoinType::LeftAnti,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                true,
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;

        let planned = DefaultDistributedPlanner::maybe_promote_to_broadcast(
            plan,
            &datafusion::config::ConfigOptions::new(),
        )
        .unwrap();
        let hash_join = planned
            .downcast_ref::<HashJoinExec>()
            .expect("null-aware join should remain a HashJoinExec");

        assert_eq!(*hash_join.join_type(), JoinType::LeftAnti);
        assert_eq!(*hash_join.partition_mode(), PartitionMode::CollectLeft);
        assert!(hash_join.null_aware);
        assert!(
            hash_join
                .right()
                .downcast_ref::<CoalescePartitionsExec>()
                .is_some(),
            "probe side must be coalesced so the join runs in one task"
        );
        assert_eq!(
            hash_join
                .right()
                .properties()
                .output_partitioning()
                .partition_count(),
            1
        );
    }

    #[test]
    fn null_aware_join_rejects_known_oversized_build_side() {
        use datafusion::{
            arrow::datatypes::{DataType, Field, Schema},
            common::{
                ColumnStatistics, JoinType, NullEquality, Statistics, stats::Precision,
            },
            physical_plan::{joins::PartitionMode, test::exec::StatisticsExec},
        };

        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        // Over `broadcast_join_threshold_bytes`, whose default is 128 MB.
        let left = Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Exact(67_108_864),
                total_byte_size: Precision::Exact(256 * 1024 * 1024),
                column_statistics: vec![ColumnStatistics::new_unknown()],
            },
            schema.as_ref().clone(),
        )) as Arc<dyn ExecutionPlan>;
        let right = Arc::new(StatisticsExec::new(
            Statistics::new_unknown(&schema),
            schema.as_ref().clone(),
        )) as Arc<dyn ExecutionPlan>;
        let plan = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(
                    Arc::new(Column::new("key", 0)) as _,
                    Arc::new(Column::new("key", 0)) as _,
                )],
                None,
                &JoinType::LeftAnti,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                true,
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;

        let error = DefaultDistributedPlanner::maybe_promote_to_broadcast(
            plan,
            &datafusion::config::ConfigOptions::new(),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains(
                "build side does not fit ballista.optimizer.broadcast_join_threshold_bytes"
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn distributed_broadcast_join_plan() -> Result<(), BallistaError> {
        use datafusion::physical_plan::joins::PartitionMode;

        let (ctx, options) = make_broadcast_test_ctx(10 * 1024 * 1024, 1, true)?;

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select count(*) from big join small on big.k = small.k",
        )
        .await?;
        for (i, stage) in stages.iter().enumerate() {
            println!("Stage {i}:\n{}", displayable(stage.as_ref()).indent(false));
        }

        let mut found_broadcast_join = false;
        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    assert_eq!(*hj.partition_mode(), PartitionMode::CollectLeft);
                    let left = hj.children()[0].clone();
                    let unresolved = left
                        .downcast_ref::<UnresolvedShuffleExec>()
                        .expect("left input should be UnresolvedShuffleExec");
                    assert!(unresolved.broadcast, "left input should be broadcast");
                    assert_eq!(unresolved.output_partition_count, 1);
                    found_broadcast_join = true;
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }
        assert!(
            found_broadcast_join,
            "expected a broadcast HashJoinExec in stages"
        );

        Ok(())
    }

    #[tokio::test]
    async fn distributed_sort_merge_join_is_never_broadcast() -> Result<(), BallistaError>
    {
        // SMJ planned (prefer_hash_join=false). A SortMergeJoinExec is never a
        // broadcast candidate, so it stays a SortMergeJoinExec over sorted
        // inputs even though the small side is well under the threshold.
        let (ctx, options) = make_broadcast_test_ctx(10 * 1024 * 1024, 1, false)?;

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select count(*) from big join small on big.k = small.k",
        )
        .await?;

        // Stage 0 holds the join, still a SortMergeJoinExec over sorted inputs
        // (no HashJoinExec, no broadcast UnresolvedShuffleExec).
        assert_plan!(stages[0].as_ref(), @"
        ShuffleWriterExec: partitioning: RoundRobinBatch(2)
          AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
            RepartitionExec: partitioning=RoundRobinBatch(2), input_partitions=1
              SortMergeJoinExec: join_type=Inner, on=[(k@0, k@0)], projection=[]
                SortExec: expr=[k@0 ASC], preserve_partitioning=[false]
                  DataSourceExec: partitions=1, partition_sizes=[1]
                SortExec: expr=[k@0 ASC], preserve_partitioning=[false]
                  DataSourceExec: partitions=1, partition_sizes=[1]
        ");

        Ok(())
    }

    #[tokio::test]
    async fn distributed_join_plan_no_broadcast_when_threshold_zero()
    -> Result<(), BallistaError> {
        use datafusion::physical_plan::joins::PartitionMode;

        let (ctx, options) = make_broadcast_test_ctx(0, 1, true)?;

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select count(*) from big join small on big.k = small.k",
        )
        .await?;

        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(unresolved) = node.downcast_ref::<UnresolvedShuffleExec>() {
                    assert!(
                        !unresolved.broadcast,
                        "no broadcast reader expected with threshold=0"
                    );
                }
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    assert_ne!(
                        *hj.partition_mode(),
                        PartitionMode::CollectLeft,
                        "no CollectLeft promotion expected with threshold=0"
                    );
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }

        Ok(())
    }

    // Across every expressible join type and both build-side orientations, any
    // CollectLeft join the static planner promotes must be broadcast-safe: a
    // CollectLeft join replicates the build (left) side to every probe task, so
    // its (post-swap) join type must be driven by the probe side. `small` is
    // under the threshold and `big` is not.
    #[tokio::test]
    async fn distributed_broadcast_only_promotes_safe_join_types()
    -> Result<(), BallistaError> {
        use crate::physical_optimizer::join_selection::collect_left_broadcast_safe;
        use datafusion::physical_plan::joins::PartitionMode;

        let sqls = [
            "select * from big join small on big.k = small.k",
            "select * from small join big on small.k = big.k",
            "select * from big left join small on big.k = small.k",
            "select * from small left join big on small.k = big.k",
            "select * from big right join small on big.k = small.k",
            "select * from small right join big on small.k = big.k",
            "select * from big full join small on big.k = small.k",
            "select * from small full join big on small.k = big.k",
        ];

        for sql in sqls {
            let (ctx, options) = make_broadcast_test_ctx(10 * 1024 * 1024, 1, true)?;
            let stages = stages_for_sql(&ctx, &options, sql).await?;

            for stage in &stages {
                let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                    vec![stage.clone() as Arc<dyn ExecutionPlan>];
                while let Some(node) = walker.pop() {
                    if let Some(hj) = node.downcast_ref::<HashJoinExec>()
                        && *hj.partition_mode() == PartitionMode::CollectLeft
                    {
                        assert!(
                            collect_left_broadcast_safe(*hj.join_type()),
                            "unsafe CollectLeft join_type={:?} promoted for `{sql}`",
                            hj.join_type()
                        );
                    }
                    walker.extend(node.children().iter().map(|c| (*c).clone()));
                }
            }
        }

        Ok(())
    }

    // When DataFusion's threshold is non-zero, DataFusion's own `JoinSelection`
    // runs during `create_physical_plan` and can stamp `CollectLeft` on a LEFT
    // join whose small side is already on the left (no swap, no join-type
    // check). The distributed planner must demote such an unsafe `CollectLeft`
    // join back to a partitioned join rather than broadcasting the outer side.
    #[tokio::test]
    async fn df_promoted_left_join_must_not_broadcast() -> Result<(), BallistaError> {
        use ballista_core::extension::SessionConfigExt;
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::common::JoinType;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::prelude::SessionConfig;

        let big_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]));
        let small_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("w", DataType::Int32, false),
        ]));
        let big_batch = RecordBatch::try_new(
            big_schema,
            vec![
                Arc::new(Int32Array::from((0..10_000).collect::<Vec<_>>())),
                Arc::new(Int32Array::from((0..10_000).collect::<Vec<_>>())),
            ],
        )
        .map_err(|e| BallistaError::General(e.to_string()))?;
        let small_batch = RecordBatch::try_new(
            small_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .map_err(|e| BallistaError::General(e.to_string()))?;

        // Pin the DF and Ballista thresholds at 10 MB each, so DF's
        // `JoinSelection` can promote on its own and the case under test does
        // not move when the shipped defaults change.
        let session_config = SessionConfig::new()
            .with_target_partitions(2)
            .set_bool("datafusion.optimizer.prefer_hash_join", true)
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                10 * 1024 * 1024,
            )
            .with_ballista_broadcast_join_threshold_bytes(10 * 1024 * 1024);
        let ctx = datafusion::prelude::SessionContext::new_with_config(session_config);
        ctx.register_batch("big", big_batch)?;
        ctx.register_batch("small", small_batch)?;
        let options = ctx.state().config().options().clone();

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select * from small left join big on small.k = big.k",
        )
        .await?;

        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    assert!(
                        !(matches!(hj.join_type(), JoinType::Left)
                            && *hj.partition_mode() == PartitionMode::CollectLeft),
                        "LEFT join must not be CollectLeft (would broadcast the \
                         outer side across probe tasks)"
                    );
                }
                if let Some(unresolved) = node.downcast_ref::<UnresolvedShuffleExec>() {
                    assert!(
                        !unresolved.broadcast,
                        "no broadcast reader expected for an unsafe LEFT join"
                    );
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }
        Ok(())
    }

    // Plans `big join small` with DataFusion's own hash-join threshold high
    // enough for its `JoinSelection` to promote to `CollectLeft`, and the
    // Ballista broadcast threshold set to `ballista_threshold_bytes`. Returns
    // the partition modes of every `HashJoinExec` across the resulting stages.
    async fn collect_left_modes_for_ballista_threshold(
        ballista_threshold_bytes: usize,
    ) -> Result<Vec<datafusion::physical_plan::joins::PartitionMode>, BallistaError> {
        use ballista_core::extension::SessionConfigExt;
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionConfig;

        let big_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]));
        let small_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("w", DataType::Int32, false),
        ]));
        let big_batch = RecordBatch::try_new(
            big_schema,
            vec![
                Arc::new(Int32Array::from((0..10_000).collect::<Vec<_>>())),
                Arc::new(Int32Array::from((0..10_000).collect::<Vec<_>>())),
            ],
        )
        .map_err(|e| BallistaError::General(e.to_string()))?;
        let small_batch = RecordBatch::try_new(
            small_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .map_err(|e| BallistaError::General(e.to_string()))?;

        // DF threshold high so DataFusion's JoinSelection promotes to
        // CollectLeft on its own; the Ballista threshold is what we vary.
        let session_config = SessionConfig::new()
            .with_target_partitions(2)
            .set_bool("datafusion.optimizer.prefer_hash_join", true)
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                10 * 1024 * 1024,
            )
            .with_ballista_broadcast_join_threshold_bytes(ballista_threshold_bytes);
        let ctx = datafusion::prelude::SessionContext::new_with_config(session_config);
        ctx.register_batch("big", big_batch)?;
        ctx.register_batch("small", small_batch)?;
        let options = ctx.state().config().options().clone();

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select * from big join small on big.k = small.k",
        )
        .await?;

        let mut modes = vec![];
        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    modes.push(*hj.partition_mode());
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }
        Ok(modes)
    }

    // DataFusion's `JoinSelection` promotes a small build side to `CollectLeft`
    // using its own session threshold. When the Ballista broadcast threshold is
    // lowered below that build size at runtime, the distributed planner must
    // demote the `CollectLeft` join back to `Partitioned` so the Ballista key is
    // authoritative; a high Ballista threshold leaves the broadcast in place.
    #[tokio::test]
    async fn df_collect_left_demoted_when_over_ballista_threshold()
    -> Result<(), BallistaError> {
        use datafusion::physical_plan::joins::PartitionMode;

        let kept = collect_left_modes_for_ballista_threshold(10 * 1024 * 1024).await?;
        assert!(
            kept.contains(&PartitionMode::CollectLeft),
            "a high Ballista threshold must keep the DataFusion-promoted CollectLeft join, got {kept:?}"
        );

        let demoted = collect_left_modes_for_ballista_threshold(8).await?;
        assert!(
            !demoted.contains(&PartitionMode::CollectLeft),
            "a Ballista threshold below the build side must demote the CollectLeft join to Partitioned, got {demoted:?}"
        );

        Ok(())
    }

    // A LEFT join with the small side on the left builds (broadcasts) the left
    // side and emits a null-padded row for every unmatched left row; each probe
    // task would emit those independently. The guard must keep it repartitioned
    // even though the small side is under the broadcast threshold.
    #[tokio::test]
    async fn distributed_left_join_small_build_not_broadcast() -> Result<(), BallistaError>
    {
        use datafusion::physical_plan::joins::PartitionMode;

        let (ctx, options) = make_broadcast_test_ctx(10 * 1024 * 1024, 1, true)?;

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select * from small left join big on small.k = big.k",
        )
        .await?;

        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    assert_ne!(
                        *hj.partition_mode(),
                        PartitionMode::CollectLeft,
                        "LEFT join with broadcast build side must not be CollectLeft"
                    );
                }
                if let Some(unresolved) = node.downcast_ref::<UnresolvedShuffleExec>() {
                    assert!(
                        !unresolved.broadcast,
                        "no broadcast reader expected for unsafe LEFT join"
                    );
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }

        Ok(())
    }

    // The static planner only promotes `HashJoinExec`. With prefer_hash_join
    // disabled the join plans as a `SortMergeJoinExec`, so no broadcast happens
    // even though the build side is under the threshold.
    #[tokio::test]
    async fn distributed_no_broadcast_when_sort_merge_join() -> Result<(), BallistaError>
    {
        use datafusion::physical_plan::joins::PartitionMode;

        let (ctx, options) = make_broadcast_test_ctx(10 * 1024 * 1024, 1, false)?;

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select count(*) from big join small on big.k = small.k",
        )
        .await?;

        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    assert_ne!(
                        *hj.partition_mode(),
                        PartitionMode::CollectLeft,
                        "no CollectLeft expected when joins are sort-merge"
                    );
                }
                if let Some(unresolved) = node.downcast_ref::<UnresolvedShuffleExec>() {
                    assert!(
                        !unresolved.broadcast,
                        "no broadcast reader expected for sort-merge join"
                    );
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn distributed_broadcast_join_plan_multi_partition_build()
    -> Result<(), BallistaError> {
        // Build a MemTable with THREE partitions on the small side, so the
        // broadcast build stage has 3 input partitions and writes 3 shuffle
        // files. The broadcast UnresolvedShuffleExec must report
        // upstream_partition_count = 3.
        let (ctx, options) = make_broadcast_test_ctx(10 * 1024 * 1024 * 1024, 3, true)?;

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select count(*) from big join small on big.k = small.k",
        )
        .await?;
        for (i, stage) in stages.iter().enumerate() {
            println!("Stage {i}:\n{}", displayable(stage.as_ref()).indent(false));
        }

        let mut max_upstream = 0;
        for stage in &stages {
            let mut walker: Vec<Arc<dyn ExecutionPlan>> =
                vec![stage.clone() as Arc<dyn ExecutionPlan>];
            while let Some(node) = walker.pop() {
                if let Some(unresolved) = node.downcast_ref::<UnresolvedShuffleExec>()
                    && unresolved.broadcast
                {
                    max_upstream = max_upstream.max(unresolved.upstream_partition_count);
                }
                walker.extend(node.children().iter().map(|c| (*c).clone()));
            }
        }
        assert!(
            max_upstream >= 2,
            "expected broadcast UnresolvedShuffleExec with upstream_partition_count >= 2, got {max_upstream}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn remove_unresolved_shuffles_broadcasts_locations() -> Result<(), BallistaError>
    {
        use ballista_core::execution_plans::ShuffleReaderExec;
        use ballista_core::serde::scheduler::{
            ExecutorEndpoint, PartitionId, PartitionLocation, PartitionStats,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));
        let unresolved =
            Arc::new(UnresolvedShuffleExec::new_broadcast(42, schema.clone(), 3))
                as Arc<dyn ExecutionPlan>;

        let make_loc = |partition_id: usize| PartitionLocation {
            map_partition_id: partition_id,
            partition_id: PartitionId {
                job_id: "job".into(),
                stage_id: 42,
                partition_id,
            },
            executor_meta: Arc::new(ExecutorEndpoint {
                id: format!("exec-{partition_id}"),
                host: "localhost".to_string(),
                port: 50050,
            }),
            partition_stats: PartitionStats::new(Some(10), None, Some(1)),
            file_id: None,
            is_sort_shuffle: false,
        };

        let mut by_partition: std::collections::HashMap<usize, Vec<PartitionLocation>> =
            Default::default();
        by_partition.insert(0, vec![make_loc(0)]);
        by_partition.insert(1, vec![make_loc(1)]);
        by_partition.insert(2, vec![make_loc(2)]);

        let mut by_stage = std::collections::HashMap::new();
        by_stage.insert(42usize, by_partition);

        let parent: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(
                unresolved,
            ),
        );

        let resolved = crate::planner::remove_unresolved_shuffles(parent, &by_stage)?;

        let resolved_child = resolved.children()[0].clone();
        let reader = resolved_child
            .downcast_ref::<ShuffleReaderExec>()
            .expect("expected resolved ShuffleReaderExec");
        assert!(reader.broadcast);
        assert_eq!(reader.upstream_partition_count, 3);
        assert_eq!(reader.partition.len(), 1);
        assert_eq!(reader.partition[0].len(), 3);

        Ok(())
    }

    #[test]
    fn resolving_an_ordered_shuffle_refuses_a_partition_with_several_locations()
    -> Result<(), BallistaError> {
        use ballista_core::execution_plans::ShuffleReaderExec;
        use ballista_core::serde::scheduler::{
            ExecutorEndpoint, PartitionId, PartitionLocation, PartitionStats,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use std::collections::HashMap;

        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("c", 0),
        ))])
        .unwrap();
        let unresolved = UnresolvedShuffleExec::new(
            42,
            schema,
            datafusion::physical_plan::Partitioning::UnknownPartitioning(2),
        )
        .with_output_ordering(Some(ordering.clone()));

        let make_loc = |partition_id: usize, map_partition_id: usize| PartitionLocation {
            map_partition_id,
            partition_id: PartitionId {
                job_id: "job".into(),
                stage_id: 42,
                partition_id,
            },
            executor_meta: Arc::new(ExecutorEndpoint {
                id: format!("exec-{map_partition_id}"),
                host: "localhost".to_string(),
                port: 50050,
            }),
            partition_stats: PartitionStats::new(Some(10), None, Some(1)),
            file_id: None,
            is_sort_shuffle: false,
        };
        let parent = |unresolved: UnresolvedShuffleExec| -> Arc<dyn ExecutionPlan> {
            Arc::new(CoalescePartitionsExec::new(Arc::new(unresolved)))
        };
        let resolve = |by_partition: HashMap<usize, Vec<PartitionLocation>>| {
            let mut by_stage = HashMap::new();
            by_stage.insert(42usize, by_partition);
            crate::planner::remove_unresolved_shuffles(
                parent(unresolved.clone()),
                &by_stage,
            )
        };

        let one_each =
            HashMap::from([(0, vec![make_loc(0, 0)]), (1, vec![make_loc(1, 1)])]);
        let resolved = resolve(one_each)?;
        let reader = resolved.children()[0]
            .downcast_ref::<ShuffleReaderExec>()
            .expect("expected resolved ShuffleReaderExec")
            .clone();
        assert_eq!(reader.properties().output_ordering(), Some(&ordering));

        let fanned_in = HashMap::from([
            (0, vec![make_loc(0, 0), make_loc(0, 1)]),
            (1, vec![make_loc(1, 2)]),
        ]);
        let err = resolve(fanned_in).expect_err("an ordered read must not fan in");
        assert!(
            err.to_string().contains("output ordering"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn rollback_resolved_shuffles_preserves_broadcast() -> Result<(), BallistaError>
    {
        use ballista_core::execution_plans::ShuffleReaderExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));
        let reader = Arc::new(
            ShuffleReaderExec::try_new_broadcast(42, vec![], schema, 3).unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        let parent: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(
                reader,
            ),
        );

        let rolled_back = crate::planner::rollback_resolved_shuffles(parent)?;
        let child = rolled_back.children()[0].clone();
        let unresolved = child
            .downcast_ref::<UnresolvedShuffleExec>()
            .expect("expected rolled-back UnresolvedShuffleExec");
        assert!(unresolved.broadcast);
        assert_eq!(unresolved.upstream_partition_count, 3);
        assert_eq!(unresolved.output_partition_count, 1);

        Ok(())
    }

    /// `RangeShuffleReaderExec` rolls back to a plain `UnresolvedShuffleExec`
    /// (info-losing on the range-ness). Re-planning walks the adapter, which
    /// re-detects the child's ordering and plants a fresh range reader.
    #[tokio::test]
    async fn rollback_resolved_shuffles_reduces_range_reader_to_plain_unresolved()
    -> Result<(), BallistaError> {
        use ballista_core::execution_plans::RangeShuffleReaderExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};

        let schema =
            Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, false)]));
        let sort_expr = PhysicalSortExpr::new_default(Arc::new(Column::new("v", 0)));
        let merge_ordering = LexOrdering::new(vec![sort_expr]).unwrap();
        let reader = Arc::new(
            RangeShuffleReaderExec::try_new(
                7,
                vec![vec![]; 4],
                schema.clone(),
                merge_ordering,
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        let parent: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(
                reader,
            ),
        );

        let rolled_back = crate::planner::rollback_resolved_shuffles(parent)?;
        let child = rolled_back.children()[0].clone();
        let unresolved = child
            .downcast_ref::<UnresolvedShuffleExec>()
            .expect("expected rolled-back UnresolvedShuffleExec");
        // The range-ness is derived at plan time; the rolled-back node carries
        // no ordering, no broadcast, no coalesce.
        assert!(!unresolved.broadcast);
        assert!(unresolved.coalesce.is_none());
        assert_eq!(unresolved.stage_id, 7);
        assert_eq!(unresolved.output_partition_count, 4);

        Ok(())
    }

    #[tokio::test]
    async fn distributed_window_plan() -> Result<(), BallistaError> {
        let ctx = datafusion_test_context("testdata").await?;
        let session_state = ctx.state();

        // simplified form of TPC-DS query 67
        let df = ctx
            .sql(
                "
                 select * from (
                     select
                         l_shipmode,
                         l_shipdate,
                         rank() over (partition by l_shipmode order by l_shipdate desc) rk
                     from lineitem
                 ) alias1
                 where rk <= 100 order by l_shipdate, rk;
                ",
            )
            .await?;

        let plan = df.into_optimized_plan()?;
        let plan = session_state.optimize(&plan)?;
        let plan = session_state.create_physical_plan(&plan).await?;

        let mut planner = DefaultDistributedPlanner::new();
        let job_uuid = Uuid::new_v4();
        let stages = planner.plan_query_stages(
            &job_uuid.to_string().into(),
            plan,
            ctx.state().config().options(),
        )?;
        for (i, stage) in stages.iter().enumerate() {
            println!("Stage {i}:\n{}", displayable(stage.as_ref()).indent(false));
        }
        /*
            expected result:
            Stage 0:
            SortShuffleWriterExec: partitioning=Hash([l_shipmode@1], 2)
              DataSourceExec: file_groups={2 groups: [[ballista/scheduler/testdata/lineitem/partition0.tbl], [ballista/scheduler/testdata/lineitem/partition1.tbl]]}, projection=[l_shipdate, l_shipmode], file_type=csv, has_header=false

            Stage 1:
            ShuffleWriterExec: partitioning: Hash([l_shipmode@0], 2)
              SortExec: expr=[l_shipdate@1 ASC NULLS LAST, rk@2 ASC NULLS LAST], preserve_partitioning=[true]
                ProjectionExec: expr=[l_shipmode@1 as l_shipmode, l_shipdate@0 as l_shipdate, rank() PARTITION BY [lineitem.l_shipmode] ORDER BY [lineitem.l_shipdate DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as rk]
                FilterExec: rank() PARTITION BY [lineitem.l_shipmode] ORDER BY [lineitem.l_shipdate DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 <= 100
                  BoundedWindowAggExec: wdw=[rank() PARTITION BY [lineitem.l_shipmode] ORDER BY [lineitem.l_shipdate DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "rank() PARTITION BY [lineitem.l_shipmode] ORDER BY [lineitem.l_shipdate DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": UInt64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
                    SortExec: expr=[l_shipmode@1 ASC NULLS LAST, l_shipdate@0 DESC], preserve_partitioning=[true]
                      UnresolvedShuffleExec: stage=1, partitioning: Hash([l_shipmode@1], 2)

            Stage 2:
            ShuffleWriterExec: partitioning: UnknownPartitioning(1)
              SortPreservingMergeExec: [l_shipdate@1 ASC NULLS LAST, rk@2 ASC NULLS LAST]
                UnresolvedShuffleExec: stage=2, partitioning: Hash([l_shipmode@0], 2)

        */

        assert_eq!(3, stages.len());

        // stage0
        let stage0 = stages[0].clone();
        let shuffle_write = downcast_exec!(stage0, SortShuffleWriterExec);
        let partitioning = shuffle_write.shuffle_output_partitioning();
        assert_eq!(2, partitioning.partition_count());
        let partition_col = match partitioning {
            Partitioning::Hash(exprs, 2) => match exprs.as_slice() {
                [col] => col.downcast_ref::<Column>(),
                _ => None,
            },
            _ => None,
        };
        assert_eq!(Some(&Column::new("l_shipmode", 1)), partition_col);

        // stage1
        let projection = downcast_exec!(stages[1].children()[0], ProjectionExec);
        let sort = downcast_exec!(projection.children()[0], SortExec);
        let filter = downcast_exec!(sort.children()[0], FilterExec);
        let window = downcast_exec!(filter.children()[0], BoundedWindowAggExec);
        let partition_by = window.partition_keys();
        let partition_by = match partition_by[..] {
            [ref col] => col.downcast_ref::<Column>(),
            _ => None,
        };
        assert_eq!(Some(&Column::new("l_shipmode", 1)), partition_by);
        assert_eq!(InputOrderMode::Sorted, window.input_order_mode);
        let sort = downcast_exec!(window.children()[0], SortExec);
        match &sort.expr().iter().collect::<Vec<_>>()[..] {
            [expr1, expr2] => {
                assert_eq!(
                    SortOptions {
                        descending: false,
                        nulls_first: false
                    },
                    expr1.options
                );
                assert_eq!(
                    Some(&Column::new("l_shipmode", 1)),
                    expr1.expr.downcast_ref()
                );
                assert_eq!(
                    SortOptions {
                        descending: true,
                        nulls_first: true
                    },
                    expr2.options
                );
                assert_eq!(
                    Some(&Column::new("l_shipdate", 0)),
                    expr2.expr.downcast_ref()
                );
            }
            _ => panic!("invalid sort {sort:?}"),
        };

        Ok(())
    }

    #[tokio::test]
    async fn roundtrip_serde_aggregate() -> Result<(), BallistaError> {
        let ctx = datafusion_test_context("testdata").await?;
        let session_state = ctx.state();

        // simplified form of TPC-H query 1
        let df = ctx
            .sql(
                "select l_returnflag, sum(l_extendedprice * 1) as sum_disc_price
            from lineitem
            group by l_returnflag
            order by l_returnflag",
            )
            .await?;

        let plan = df.into_optimized_plan()?;
        let plan = session_state.optimize(&plan)?;
        let plan = session_state.create_physical_plan(&plan).await?;

        let mut planner = DefaultDistributedPlanner::new();
        let job_uuid = Uuid::new_v4();
        let stages = planner.plan_query_stages(
            &job_uuid.to_string().into(),
            plan,
            ctx.state().config().options(),
        )?;

        let partial_hash = stages[0].children()[0].clone();
        let partial_hash_serde =
            roundtrip_operator(&ctx.task_ctx(), partial_hash.clone())?;

        let partial_hash = downcast_exec!(partial_hash, AggregateExec);
        let partial_hash_serde = downcast_exec!(partial_hash_serde, AggregateExec);

        assert_eq!(
            format!("{partial_hash:?}"),
            format!("{partial_hash_serde:?}")
        );

        Ok(())
    }

    /// A one-partition table `small` and a two-partition table `big`, both with
    /// a single nullable Int32 column `k`.
    fn small_big_ctx() -> Result<datafusion::prelude::SessionContext, BallistaError> {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;
        use datafusion::prelude::{SessionConfig, SessionContext};

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let batch = |keys: Vec<i32>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(keys))])
                .map_err(|e| BallistaError::General(e.to_string()))
        };
        // The scheduler enforces round-robin repartitioning off.
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(2)
                .with_round_robin_repartition(false),
        );
        ctx.register_batch("small", batch(vec![1, 2])?)?;
        // Two partitions, so the probe side has something to coalesce.
        let big = MemTable::try_new(
            schema.clone(),
            vec![
                vec![batch((0..100).collect())?],
                vec![batch((100..200).collect())?],
            ],
        )?;
        ctx.register_table("big", Arc::new(big))?;
        Ok(ctx)
    }

    #[tokio::test]
    async fn nested_loop_join_probe_gets_one_partition_stage() -> Result<(), BallistaError>
    {
        let ctx = small_big_ctx()?;
        let options = ctx.state().config().options().clone();

        let stages = stages_for_sql(
            &ctx,
            &options,
            "select * from small left join big on small.k < big.k",
        )
        .await?;

        assert_eq!(stages.len(), 2);
        assert_plan!(stages[0].as_ref(), @r"
        ShuffleWriterExec: partitioning: UnknownPartitioning(1)
          CoalescePartitionsExec
            DataSourceExec: partitions=2, partition_sizes=[1, 1]
        ");
        assert_plan!(stages[1].as_ref(), @r"
        ShuffleWriterExec: partitioning: UnknownPartitioning(1)
          NestedLoopJoinExec: join_type=Left, filter=k@0 < k@1
            DataSourceExec: partitions=1, partition_sizes=[1]
            UnresolvedShuffleExec: stage=1, partitioning: UnknownPartitioning(1)
        ");

        Ok(())
    }

    #[tokio::test]
    async fn null_aware_join_keeps_its_probe_coalesce() -> Result<(), BallistaError> {
        let ctx = small_big_ctx()?;
        let options = ctx.state().config().options().clone();

        // The aggregate cuts a stage above the join, which reruns
        // `EnsureRequirements` over it.
        let stages = stages_for_sql(
            &ctx,
            &options,
            "select count(*) from small where k not in (select k from big)",
        )
        .await?;

        assert_eq!(stages.len(), 5);
        assert_plan!(stages[2].as_ref(), @r"
        ShuffleWriterExec: partitioning: UnknownPartitioning(1)
          HashJoinExec: mode=CollectLeft, join_type=LeftAnti, on=[(k@0, k@0)], projection=[], null_aware
            UnresolvedShuffleExec: stage=1, broadcast=true, upstream_partitions: 1
            CoalescePartitionsExec
              UnresolvedShuffleExec: stage=2, partitioning: UnknownPartitioning(2)
        ");

        Ok(())
    }

    /// Plans `sql` on `ctx` and splits the physical plan into query stages.
    async fn stages_for_sql(
        ctx: &datafusion::prelude::SessionContext,
        options: &datafusion::config::ConfigOptions,
        sql: &str,
    ) -> Result<Vec<Arc<dyn ShuffleWriter>>, BallistaError> {
        let plan = ctx.sql(sql).await?.into_optimized_plan()?;
        let plan = ctx.state().create_physical_plan(&plan).await?;

        let job_uuid = Uuid::new_v4();
        DefaultDistributedPlanner::new().plan_query_stages(
            &job_uuid.to_string().into(),
            plan,
            options,
        )
    }

    fn make_broadcast_test_ctx(
        threshold_bytes: usize,
        small_partitions: usize,
        prefer_hash_join: bool,
    ) -> Result<
        (
            datafusion::prelude::SessionContext,
            datafusion::config::ConfigOptions,
        ),
        BallistaError,
    > {
        use ballista_core::extension::SessionConfigExt;
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionConfig;

        let big_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]));
        let small_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("name", DataType::Int32, false),
        ]));

        let big_batch = RecordBatch::try_new(
            big_schema.clone(),
            vec![
                Arc::new(Int32Array::from((0..1000).collect::<Vec<i32>>())),
                Arc::new(Int32Array::from(
                    (0..1000).map(|i| i * 2).collect::<Vec<i32>>(),
                )),
            ],
        )
        .map_err(|e| BallistaError::General(e.to_string()))?;

        let mk_small = || -> Result<RecordBatch, BallistaError> {
            RecordBatch::try_new(
                small_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2])),
                    Arc::new(Int32Array::from(vec![10, 20])),
                ],
            )
            .map_err(|e| BallistaError::General(e.to_string()))
        };

        let session_config = SessionConfig::new()
            .with_target_partitions(2)
            .with_ballista_broadcast_join_threshold_bytes(threshold_bytes)
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                0,
            )
            .set_bool("datafusion.optimizer.prefer_hash_join", prefer_hash_join);
        let ctx = datafusion::prelude::SessionContext::new_with_config(session_config);
        ctx.register_batch("big", big_batch)?;

        if small_partitions <= 1 {
            let small_batch = mk_small()?;
            ctx.register_batch("small", small_batch)?;
        } else {
            let mut partitions: Vec<Vec<RecordBatch>> =
                Vec::with_capacity(small_partitions);
            for _ in 0..small_partitions {
                partitions.push(vec![mk_small()?]);
            }
            let small_table = MemTable::try_new(small_schema, partitions)
                .map_err(|e| BallistaError::General(e.to_string()))?;
            ctx.register_table("small", Arc::new(small_table))?;
        }

        let options = ctx.state().config().options().clone();
        Ok((ctx, (*options).clone()))
    }

    /// `(v: Int64, pid: Int32)` over two input partitions, `pid` being the id a
    /// client would have computed.
    fn partition_id_source() -> Arc<dyn ExecutionPlan> {
        use datafusion::arrow::array::{Int32Array, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;

        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, false),
            Field::new("pid", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![0, 1, 2])),
            ],
        )
        .unwrap();
        MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch]],
            schema,
            None,
        )
        .unwrap()
    }

    /// Stands in for whatever consumes a shuffle: selects the first `n` columns.
    fn project_leading_columns(
        input: Arc<dyn ExecutionPlan>,
        n: usize,
    ) -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_plan::projection::ProjectionExpr;

        let schema = input.schema();
        let exprs: Vec<ProjectionExpr> = schema
            .fields()
            .iter()
            .take(n)
            .enumerate()
            .map(|(i, f)| {
                ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone())
            })
            .collect();
        Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
    }

    #[test]
    fn partition_id_repartition_ends_its_stage_in_a_partition_id_writer()
    -> Result<(), BallistaError> {
        let marker = Arc::new(PartitionIdRepartitionExec::try_new(
            partition_id_source(),
            1,
            4,
        )?);
        let plan = project_leading_columns(marker, 1);

        let mut planner = DefaultDistributedPlanner::new();
        let stages = planner.plan_query_stages(
            &"job".into(),
            plan,
            &datafusion::config::ConfigOptions::default(),
        )?;

        // One stage for what is below the boundary, one for what reads it.
        assert_eq!(stages.len(), 2);

        // The shuffle's schema has no id column, and neither does what reads it.
        let written: Vec<_> = stages[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(written, ["v"]);

        assert_plan!(stages[0].as_ref(), @r"
        SortShuffleWriterExec: partitioning=UnknownPartitioning(4), partition_id_column=pid@1
          DataSourceExec: partitions=2, partition_sizes=[1, 1]
        ");
        assert_plan!(stages[1].as_ref(), @r"
        ShuffleWriterExec: partitioning: UnknownPartitioning(4)
          ProjectionExec: expr=[v@0 as v]
            UnresolvedShuffleExec: stage=1, partitioning: UnknownPartitioning(4)
        ");
        Ok(())
    }

    /// Consecutive markers become separate stages, each fed by the one before.
    #[test]
    fn partition_id_repartitions_stack_into_separate_stages() -> Result<(), BallistaError>
    {
        use datafusion::physical_plan::projection::ProjectionExpr;

        let first = Arc::new(PartitionIdRepartitionExec::try_new(
            partition_id_source(),
            1,
            4,
        )?);
        // The consumer of the first shuffle computes a second id for the next.
        let widened: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("v", 0)), "v".to_string()),
                ProjectionExpr::new(Arc::new(Column::new("v", 0)), "pid2".to_string()),
            ],
            first,
        )?);
        let second = Arc::new(PartitionIdRepartitionExec::try_new(widened, 1, 3)?);

        let mut planner = DefaultDistributedPlanner::new();
        let stages = planner.plan_query_stages(
            &"job".into(),
            second,
            &datafusion::config::ConfigOptions::default(),
        )?;

        // first shuffle, second shuffle, and the final stage reading the second.
        assert_eq!(stages.len(), 3);
        assert_plan!(stages[0].as_ref(), @r"
        SortShuffleWriterExec: partitioning=UnknownPartitioning(4), partition_id_column=pid@1
          DataSourceExec: partitions=2, partition_sizes=[1, 1]
        ");
        assert_plan!(stages[1].as_ref(), @r"
        SortShuffleWriterExec: partitioning=UnknownPartitioning(3), partition_id_column=pid2@1
          ProjectionExec: expr=[v@0 as v, v@0 as pid2]
            UnresolvedShuffleExec: stage=1, partitioning: UnknownPartitioning(4)
        ");
        Ok(())
    }

    /// A client submitting over gRPC encodes the plan with the physical extension
    /// codec and the scheduler decodes it before planning. The marker must plan
    /// the same after that round trip.
    #[tokio::test]
    async fn partition_id_repartition_plans_the_same_after_submission()
    -> Result<(), BallistaError> {
        let marker = Arc::new(PartitionIdRepartitionExec::try_new(
            partition_id_source(),
            1,
            4,
        )?);
        let plan = project_leading_columns(marker, 1);
        let ctx = datafusion::prelude::SessionContext::new();

        let submitted = roundtrip_operator(&ctx.task_ctx(), plan)?;

        let mut planner = DefaultDistributedPlanner::new();
        let stages = planner.plan_query_stages(
            &"job".into(),
            submitted,
            &datafusion::config::ConfigOptions::default(),
        )?;
        assert_eq!(stages.len(), 2);
        let writer = downcast_exec!(stages[0], SortShuffleWriterExec);
        assert_eq!(
            writer.routing(),
            &ShuffleRouting::PartitionId {
                column: 1,
                partition_count: 4
            }
        );
        Ok(())
    }

    pub(super) fn roundtrip_operator(
        ctx: &TaskContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>, BallistaError> {
        let codec: BallistaCodec<LogicalPlanNode, PhysicalPlanNode> =
            BallistaCodec::default();
        let proto: datafusion_proto::protobuf::PhysicalPlanNode =
            datafusion_proto::protobuf::PhysicalPlanNode::try_from_physical_plan(
                plan.clone(),
                codec.physical_extension_codec(),
            )?;
        let result_exec_plan: Arc<dyn ExecutionPlan> =
            (proto).try_into_physical_plan(ctx, codec.physical_extension_codec())?;
        Ok(result_exec_plan)
    }
}
