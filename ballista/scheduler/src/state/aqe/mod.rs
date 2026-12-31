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

use crate::cache::{CACHE_DATA_LOST, is_external_stage_id};
use crate::config::SchedulerConfig;
use crate::display::print_stage_metrics;
use crate::scheduler_server::event::QueryStageSchedulerEvent;
use crate::scheduler_server::timestamp_millis;
use crate::state::aqe::adaptive_rules::AdaptiveRules;
use crate::state::aqe::execution_plan::{ExchangeExec, RangeRepartitionRouting};
use crate::state::aqe::planner::{AdaptivePlanner, AdaptiveStageInfo};
use crate::state::execution_graph::{
    ExecutionGraph, ExecutionGraphBox, ExecutionStage, ResolvedStage, RunningTaskInfo,
    StageOutput,
};
use crate::state::execution_stage::{
    RunningStage, TaskInfo, external_fetch_failures, external_inputs,
    reads_external_data_on,
};
use crate::state::task_manager::UpdatedStages;
use ballista_core::JobId;
use ballista_core::error::BallistaError;
use ballista_core::execution_plans::{
    PartitionedBoundedWindowAggExec, PrefixMergeExec, RangeFilterExec, cut_partitions,
    merge_runtime_stats_reports, prefix_merge_window_state, repartition_routing_expr,
};
use ballista_core::serde::BallistaPhysicalExtensionCodec;
use ballista_core::serde::protobuf::failed_task::FailedReason;
use ballista_core::serde::protobuf::job_status::Status;
use ballista_core::serde::protobuf::{
    FailedJob, FailedTask, JobStatus, ResultLost, RunningJob, SuccessfulJob, TaskStatus,
    job_status, task_status,
};
use ballista_core::serde::scheduler::{
    ExecutorEndpoint, ExecutorMetadata, PartitionLocation,
};
use datafusion::common::DataFusionError;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::windows::WindowExpr;
use datafusion::prelude::SessionConfig;
use datafusion::scalar::ScalarValue;
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use log::{debug, error, info, warn};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::vec;

// TODO: the AQE planner runs DataFusion's DefaultPhysicalPlanner with a
// list of PhysicalOptimizerRules and never goes through
// DefaultDistributedPlanner::plan_query_stages_internal, so neither
// maybe_promote_to_broadcast nor the HashJoinExec(CollectLeft) shuffle
// lowering fire here. Joins that would broadcast under the default
// planner stay on the Partitioned shuffle path. Move the lowering into
// an AQE optimizer rule in a follow-up PR.

mod adapter;
pub mod adaptive_rules;
pub(crate) mod coalesce;
pub(crate) mod execution_plan;
pub mod optimizer_rule;
pub(crate) mod plan_change_log;
pub mod planner;
pub(crate) mod reuse_exchange;
mod runtime_filter;
mod runtime_filter_planner;
pub(crate) mod skew_join;
#[cfg(test)]
mod test;

/// Adaptive Execution Graph
///
/// Implementation of [ExecutionGraph] which computes DAG in runtime, hance
/// it can add, remove or change stages based on collected statistics.
///
/// It has been implemented on top of [AdaptivePlanner] which runs set of predefined
/// optimizers.
///
/// Current implementation covers:
/// - join reordering
/// - elimination of stages which do not produce data (initial implementation)
/// - executor failure: the lost output of finished stages is rerun if the job
///   still needs it, then the stages that read it are planned again. The number
///   of attempts is limited, see [SchedulerConfig::task_max_failures] and
///   [SchedulerConfig::stage_max_failures]
/// - ...
///
/// with many limitations, such as:
///
/// - does not rebuild `DataFrame::cache()` data lost with an executor, the job
///   fails instead
/// - dynamically coalescing shuffle partitions, not supported yet
/// - does not switch from hash join to sort merge join
/// - does not switch from streaming aggregation to hash aggregation
/// - ...
///
/// Those functionalities are yet to be implemented.
///
/// Note, this [AdaptiveExecutionGraph] is a fork of [crate::state::execution_graph::StaticExecutionGraph],
/// with changes needed to support adaptive execution. Notable change is that stages are
/// [ExecutionStage::Resolved] when they are returned from [AdaptivePlanner]. A stage is
/// [ExecutionStage::UnResolved] only while input it lost is rerun, until [AdaptivePlanner]
/// returns it again.
#[derive(Debug, Clone)]
pub(crate) struct AdaptiveExecutionGraph {
    /// Scheduler currently curating this job, if known.
    scheduler_id: Option<String>,
    /// Adaptive Planner to be used with this execution graph
    planner: AdaptivePlanner,
    runtime_filters: Option<runtime_filter::RuntimeFilterRegistry>,
    /// ID for this job
    job_id: JobId,
    /// Job name, can be empty string
    job_name: String,
    /// Session ID for this job
    session_id: String,
    /// Status of this job
    status: JobStatus,
    /// Timestamp of when this job was submitted
    queued_at: u64,
    /// Job start time
    start_time: u64,
    /// Job end time
    end_time: u64,
    /// Map from Stage ID -> ExecutionStage
    stages: HashMap<usize, ExecutionStage>,
    /// Stages retired after an AQE replan made them redundant. Tracked
    /// separately from `stages` because `is_successful()` requires every
    /// stage in the map to be Successful: a cancelled stage left behind in
    /// a non-Successful state would block job completion forever. Late
    /// task statuses for these stage ids are discarded instead of erroring.
    /// Outstanding vcore reservations are tracked separately by TaskManager,
    /// so they can outlive the entire execution graph.
    retired_stages: HashSet<usize>,

    /// Locations of this `ExecutionGraph` final output locations
    output_locations: Vec<PartitionLocation>,
    /// Failed stage attempts, record the failed stage attempts to limit the retry times.
    /// Map from Stage ID -> Set<Stage_ATTPMPT_NUM>
    failed_stage_attempts: HashMap<usize, HashSet<usize>>,
    /// See [`SchedulerExtensions::task_max_failures`].
    task_max_failures: usize,
    /// See [`SchedulerExtensions::stage_max_failures`].
    stage_max_failures: usize,
    /// The tasks a rolled-back stage has started so far, by stage id, until it
    /// runs again. Its next tasks are numbered after them: an executor finds a
    /// task, and the shuffle files it wrote, by the stage and task id alone, so
    /// it would mix up two tasks with the same id.
    previous_tasks: HashMap<usize, Vec<TaskInfo>>,
    /// Session config for this job
    session_config: Arc<SessionConfig>,
    /// Logical plan as a human-readable string, captured at submission time.
    logical_plan: Option<String>,
}

/// What the scheduler, rather than the job's session, adds to planning a job
/// adaptively and to recovering it.
#[derive(Debug, Clone)]
pub(crate) struct SchedulerExtensions {
    /// The codec the scheduler ships stages with, which exchange reuse
    /// matches stages on.
    pub(crate) physical_codec: Arc<dyn PhysicalExtensionCodec>,
    /// See [`SchedulerConfig::adaptive_rules`](crate::config::SchedulerConfig::adaptive_rules).
    pub(crate) adaptive_rules: Option<Arc<dyn AdaptiveRules>>,
    /// See [`SchedulerConfig::task_max_failures`](crate::config::SchedulerConfig::task_max_failures).
    pub(crate) task_max_failures: usize,
    /// See [`SchedulerConfig::stage_max_failures`](crate::config::SchedulerConfig::stage_max_failures).
    pub(crate) stage_max_failures: usize,
}

impl Default for SchedulerExtensions {
    fn default() -> Self {
        let config = SchedulerConfig::default();
        Self {
            physical_codec: Arc::new(BallistaPhysicalExtensionCodec::default()),
            adaptive_rules: None,
            task_max_failures: config.task_max_failures,
            stage_max_failures: config.stage_max_failures,
        }
    }
}

impl AdaptiveExecutionGraph {
    /// Creates a new `ExecutionGraph` from a physical execution plan.
    ///
    /// This will use the `DistributedPlanner` to break the plan into stages
    /// and build the DAG structure needed for distributed execution.
    pub(crate) async fn try_new(
        scheduler_id: &str,
        job_id: &JobId,
        job_name: &str,
        ctx: &SessionContext,
        logical_plan: &LogicalPlan,
        queued_at: u64,
        extensions: SchedulerExtensions,
    ) -> ballista_core::error::Result<Self> {
        let planner = AdaptivePlanner::try_new(
            ctx,
            logical_plan,
            job_id.clone(),
            extensions.adaptive_rules,
        )
        .await?
        .with_physical_codec(extensions.physical_codec);
        let logical_plan = Some(logical_plan.display_indent().to_string());

        Self::try_new_with_planner(
            scheduler_id,
            job_id,
            job_name,
            ctx,
            planner,
            logical_plan,
            queued_at,
            extensions.task_max_failures,
            extensions.stage_max_failures,
        )
    }

    /// Creates a new `ExecutionGraph` from an already-built physical plan.
    ///
    /// The plan is prepared and staged by [`AdaptivePlanner::try_new_from_physical`];
    /// the graph has no logical plan to display.
    pub(crate) fn try_new_from_physical(
        scheduler_id: &str,
        job_id: &JobId,
        job_name: &str,
        ctx: &SessionContext,
        physical_plan: Arc<dyn ExecutionPlan>,
        queued_at: u64,
        extensions: SchedulerExtensions,
    ) -> ballista_core::error::Result<Self> {
        let planner = AdaptivePlanner::try_new_from_physical(
            ctx,
            physical_plan,
            job_id.clone(),
            extensions.adaptive_rules,
        )?
        .with_physical_codec(extensions.physical_codec);

        Self::try_new_with_planner(
            scheduler_id,
            job_id,
            job_name,
            ctx,
            planner,
            None,
            queued_at,
            extensions.task_max_failures,
            extensions.stage_max_failures,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn try_new_with_planner(
        scheduler_id: &str,
        job_id: &JobId,
        job_name: &str,
        ctx: &SessionContext,
        mut planner: AdaptivePlanner,
        logical_plan: Option<String>,
        queued_at: u64,
        task_max_failures: usize,
        stage_max_failures: usize,
    ) -> ballista_core::error::Result<Self> {
        let session_id = ctx.session_id();
        let session_config = Arc::new(ctx.copied_config());
        let started_at = timestamp_millis();

        // initial plans should have at least one stage to run,
        // also, there should be no stages to cancel at this point
        let (stages_to_run, stages_to_cancel) = planner.actionable_stages()?;
        let runnable = stages_to_run.ok_or(BallistaError::General(format!(
            "provided plan does not have any stages to run! job_id: {}",
            job_id
        )))?;

        if !stages_to_cancel.is_empty() {
            Err(BallistaError::General(format!(
                "provided plan should not have stages to cancel at this point! job_id: {}",
                job_id
            )))?
        }

        let stages: ballista_core::error::Result<HashMap<usize, ExecutionStage>> =
            runnable
                .into_iter()
                .map(|s| Self::create_resolved_stage(session_config.clone(), s, 0))
                .collect();
        let stages = stages?;

        let filter_config = session_config
            .options()
            .extensions
            .get::<ballista_core::config::BallistaConfig>();
        let runtime_filters = filter_config
            .filter(|config| config.runtime_filter_enabled())
            .map(|_| {
                let mut registry = runtime_filter::RuntimeFilterRegistry::default();
                for (&id, stage) in &stages {
                    registry.register(
                        id,
                        stage.plan(),
                        planner.probe_bindings(id, stage.plan()),
                    );
                }
                registry
            });

        Ok(Self {
            planner,
            runtime_filters,
            scheduler_id: Some(scheduler_id.to_string()),
            job_id: job_id.to_owned(),
            job_name: job_name.to_owned(),
            session_id: session_id.to_string(),

            status: JobStatus {
                job_id: job_id.to_string(),
                job_name: job_name.to_string(),
                status: Some(Status::Running(RunningJob {
                    queued_at,
                    started_at,
                    scheduler: scheduler_id.to_string(),
                    pipelined_output_locations: vec![],
                })),
            },
            queued_at,
            start_time: started_at,
            end_time: 0,
            stages,
            retired_stages: HashSet::new(),
            output_locations: vec![],
            failed_stage_attempts: HashMap::new(),
            task_max_failures,
            stage_max_failures,
            previous_tasks: HashMap::new(),
            session_config,
            logical_plan,
        })
    }
}

impl AdaptiveExecutionGraph {
    fn create_resolved_stage(
        session_config: Arc<SessionConfig>,
        stage: AdaptiveStageInfo,
        stage_attempt_num: usize,
    ) -> ballista_core::error::Result<(usize, ExecutionStage)> {
        let stage_id = stage.plan.stage_id();
        let mut inputs = stage.inputs;
        inputs.extend(external_inputs(stage.plan.as_ref()));
        let stage = ExecutionStage::Resolved(ResolvedStage::new(
            stage_id,
            stage_attempt_num,
            stage.plan,
            vec![], // we do not know output links at this moment
            inputs,
            HashSet::new(),
            session_config,
        ));

        Ok((stage_id, stage))
    }

    /// Processing stage status update after task status changing.
    /// `lost_outputs` are the stages, and the executors their output was on,
    /// that tasks failed to fetch from.
    fn processing_stages_update(
        &mut self,
        updated_stages: UpdatedStages,
        lost_outputs: HashSet<(usize, String)>,
    ) -> ballista_core::error::Result<Vec<QueryStageSchedulerEvent>> {
        let job_id = self.job_id().to_owned();
        let mut has_resolved = false;
        let mut job_err_msg = "".to_owned();

        for stage_id in updated_stages.resolved_stages {
            self.resolve_stage(stage_id)?;
            has_resolved = true;
        }

        for stage_id in updated_stages.successful_stages {
            self.succeed_stage(stage_id);
        }

        // Fail the stage and also abort the job
        for (stage_id, err_msg) in &updated_stages.failed_stages {
            job_err_msg =
                format!("Job failed due to stage {stage_id} failed: {err_msg}\n");
        }

        let mut events = vec![];
        let readers = updated_stages.rollback_running_stages;
        // Only handle the rollback logic when there are no failed stages
        if updated_stages.failed_stages.is_empty()
            && !(readers.is_empty() && lost_outputs.is_empty())
        {
            let running_tasks_to_cancel =
                self.recover_from_fetch_failures(readers.into_keys(), lost_outputs)?;

            if !running_tasks_to_cancel.is_empty() {
                events.push(QueryStageSchedulerEvent::CancelTasks(
                    running_tasks_to_cancel,
                ));
            }
        }

        if !updated_stages.failed_stages.is_empty() {
            info!("Job {job_id} is failed");
            self.fail_job(job_err_msg.clone());
            events.push(QueryStageSchedulerEvent::JobRunningFailed {
                job_id,
                fail_message: job_err_msg,
                queued_at: self.queued_at,
                failed_at: timestamp_millis(),
            });
        } else if self.is_successful() {
            // If this ExecutionGraph is successful, finish it
            debug!("Job {job_id} is success, finalizing output partitions ...");
            self.succeed_job()?;
            events.push(QueryStageSchedulerEvent::JobFinished {
                job_id,
                queued_at: self.queued_at,
                completed_at: timestamp_millis(),
            });
        } else if has_resolved {
            events.push(QueryStageSchedulerEvent::JobUpdated(job_id))
        }
        Ok(events)
    }

    /// Recover the range-repartition routing (cuts + routing expression)
    /// from a completed stage's merged runtime-stats sketches. Caller must
    /// have already established via `range_repartition_routing_expr` that
    /// the stage's plan warrants routing, and passes the recovered expr in.
    ///
    /// `Ok(None)` means the stage has a single output partition, so there is
    /// no boundary to route across. `Err` means the stage's plan says it
    /// should route but something went wrong recovering the cuts — an
    /// invariant break, not a soft fallback (would misroute real data
    /// downstream).
    ///
    /// Every other stage gets routing back even when its cuts are empty. A
    /// boundary always has a consuming `RangeFilterExec`, which resolves its
    /// bounds from the routing parked on that boundary, so declining to park
    /// leaves the filter unresolvable rather than saving anyone work.
    fn repartition_routing(
        running_stage: &RunningStage,
        routing_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    ) -> ballista_core::error::Result<Option<RangeRepartitionRouting>> {
        let stage_id = running_stage.stage_id;
        if running_stage.runtime_stats_reports.is_empty() {
            return Err(BallistaError::General(format!(
                "range-repartition stage {stage_id}: no runtime-stats reports"
            )));
        }
        let reports = running_stage
            .runtime_stats_reports
            .iter()
            .map(|task| task.report.clone())
            .collect::<Vec<_>>();
        let merged = merge_runtime_stats_reports(&reports).map_err(|err| {
            BallistaError::General(format!(
                "range-repartition stage {stage_id}: merge_reports failed: {err}"
            ))
        })?;
        // A range-repartition stage produces exactly one report group (its
        // single routing expression); any other count is a shape bug.
        let entry = match merged.as_slice() {
            [entry] => entry,
            groups => {
                return Err(BallistaError::General(format!(
                    "range-repartition stage {stage_id}: merge_reports returned {} groups, expected 1",
                    groups.len()
                )));
            }
        };
        if entry.partition_count < 2 {
            // K=1: single output partition — no cuts needed, no routing to
            // recover. Everything flows to the one downstream partition.
            debug!(
                "range-repartition stage {stage_id}: K={}, no routing needed",
                entry.partition_count
            );
            return Ok(None);
        }
        if entry.cuts.is_empty() && entry.null_count != entry.total_rows {
            // entirely NULL or empty are valid but degenerate cases
            return Err(BallistaError::General(format!(
                "range-repartition stage {stage_id}: {} rows ({} NULL), K={}, \
                 but no cuts (sketch missed)",
                entry.total_rows, entry.null_count, entry.partition_count
            )));
        }
        Ok(Some(RangeRepartitionRouting {
            cuts: entry.cuts.clone(),
            nulls_first: entry.nulls_first,
            routing_expr,
        }))
    }

    /// Prefix-merge the window state a completed stage reported, and bind the
    /// result to the `PrefixMergeExec` waiting on it downstream.
    ///
    /// No-op for the overwhelming majority of stages, which report no window
    /// state at all. When a stage did report, failing to find its consumer is
    /// an error rather than a skip: the state exists precisely because a
    /// `PrefixMergeExec` downstream cannot produce correct values without it.
    fn resolve_prefix_merge_state(
        &self,
        stage_id: usize,
    ) -> ballista_core::error::Result<()> {
        let Some(ExecutionStage::Running(stage)) = self.stages.get(&stage_id) else {
            return Ok(());
        };
        if stage.window_state_reports.is_empty() {
            return Ok(());
        }
        let reports = stage.window_state_reports.clone();
        let mut resolved = 0usize;
        self.planner
            .plan
            .apply(|node| {
                let Some(prefix_merge) = node.downcast_ref::<PrefixMergeExec>() else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                // Each PrefixMergeExec consumes exactly one upstream stage —
                // the one behind the state-sync boundary directly below it.
                if descend_to_boundary_stage_id(prefix_merge.input()) != Some(stage_id) {
                    return Ok(TreeNodeRecursion::Continue);
                }
                let window_expr = descend_to_window_expr(prefix_merge.input())
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "PrefixMergeExec over stage {stage_id} has no window \
                             operator below it to interpret its state against"
                        ))
                    })?;
                let partition_count = prefix_merge
                    .input()
                    .properties()
                    .output_partitioning()
                    .partition_count();
                let prefixes =
                    prefix_merge_window_state(&reports, &window_expr, partition_count)?;
                prefix_merge.resolve_state(prefixes)?;
                resolved += 1;
                Ok(TreeNodeRecursion::Continue)
            })
            .map_err(|e| BallistaError::General(e.to_string()))?;
        if resolved == 0 {
            return Err(BallistaError::General(format!(
                "stage {stage_id} reported {} window-state entries but no \
                 PrefixMergeExec consumes them; the correction would be dropped",
                reports.len()
            )));
        }
        Ok(())
    }

    /// Return the set of stage ids the replan cancelled
    fn update_stage_progress(
        &mut self,
        stage_id: usize,
        is_completed: bool,
        locations: Vec<PartitionLocation>,
    ) -> ballista_core::error::Result<HashSet<usize>> {
        self.planner
            .update_exchange_locations(stage_id, locations)?;

        if is_completed {
            // A replan can drop a stage that still has tasks in flight. Its
            // output is no longer part of the plan, and erroring here fails the
            // whole task-status update, which the caller only logs — hanging
            // the job.
            if !self.planner.is_stage_active(stage_id) {
                debug!("ignoring completion for superseded stage {stage_id}");
                return Ok(HashSet::new());
            }
            self.resolve_prefix_merge_state(stage_id)?;
            let partitions = self.planner.take_stage_output_partitions(stage_id)?;

            let maybe_stage = self.stages.get(&stage_id);
            let column_statistics = match maybe_stage {
                Some(ExecutionStage::Running(stage)) => stage.output_column_stats(),
                _ => Vec::new(),
            };

            // Range-repartition stages need overlap-based remap of their partitions
            let partitions = if let Some(ExecutionStage::Running(stage)) = maybe_stage
                && let Some(routing_expr) = repartition_routing_expr(stage.plan.as_ref())?
                // A stage that reruns lost output keeps its cuts, which the
                // filters above its exchange may have taken already.
                && let Some(routing) = match self.planner.repartition_routing(stage_id) {
                    Some(routing) => Some(routing),
                    None => Self::repartition_routing(stage, routing_expr)?,
                } {
                let reports = &stage.runtime_stats_reports;
                // Reader-side halos widen each partition's effective
                // range to `[cuts[k-1] - halo_lo, cuts[k] + halo_hi)`;
                // files straddling that band must route to both sides.
                // Range-repartition boundaries always have a consuming
                // RFE (writer produces straddler duplicates that only
                // the reader-side filter can trim), so the walker errors
                // if none is found.
                let (halo_lo, halo_hi) = downstream_halos(&self.planner.plan, stage_id)
                    .map_err(|err| {
                    BallistaError::General(format!(
                        "range-repartition stage {stage_id}: halo lookup failed: {err}"
                    ))
                })?;
                let remapped = cut_partitions(
                    partitions,
                    reports,
                    &routing.cuts,
                    &halo_lo,
                    &halo_hi,
                    routing.nulls_first,
                )
                .map_err(|err| {
                    BallistaError::General(format!(
                        "range-repartition stage {stage_id}: overlap remap failed: {err}"
                    ))
                })?;
                // Save boundaries to ExchangeExec so they are there for resolve_stage_partitions
                self.planner.set_repartition_routing(stage_id, routing)?;
                remapped
            } else {
                partitions
            };
            self.planner.resolve_stage_partitions(
                stage_id,
                partitions.clone(),
                column_statistics,
            )?;

            let (stages_left, stages_to_cancel) = self.launch_runnable_stages()?;
            if !stages_left {
                // There is no more tasks to run
                // we update output locations
                self.output_locations = partitions.into_iter().flatten().collect();
            }

            Ok(stages_to_cancel)
        } else {
            Ok(HashSet::new())
        }
    }

    /// Launches the stages the planner can run, and retires the ones a replan
    /// cancelled. Returns whether any stage is left to run, and the ids of the
    /// cancelled ones.
    fn launch_runnable_stages(
        &mut self,
    ) -> ballista_core::error::Result<(bool, HashSet<usize>)> {
        let (runnable, stages_to_cancel) = self.planner.actionable_stages()?;
        let stages_left = runnable.is_some();

        // at the moment planner returns all runnable stages
        // but some of them could already be running, so we need to
        // filter them at the moment
        //
        // TODO: mark stage as running to avoid returning it back
        for stage in runnable.into_iter().flatten() {
            let stage_attempt_num = match self.stages.get(&stage.plan.stage_id()) {
                None => 0,
                // The stage was rolled back, and has all its input again.
                Some(ExecutionStage::UnResolved(stage)) => stage.stage_attempt_num,
                Some(_) => continue,
            };
            let (stage_id, stage) = Self::create_resolved_stage(
                self.session_config.clone(),
                stage,
                stage_attempt_num,
            )?;
            if let Some(registry) = &mut self.runtime_filters {
                registry.register(
                    stage_id,
                    stage.plan(),
                    self.planner.probe_bindings(stage_id, stage.plan()),
                );
            }
            self.stages.insert(stage_id, stage);
        }
        // Drop stages the replan cancelled from both the planner and
        // graph. Tasks already dispatched may still finish; statuses
        // for their retired stage ids are ignored below.
        for stage_id in stages_to_cancel.iter() {
            self.planner.cancel_stage(*stage_id)?;
            self.retire_cancelled_stage(*stage_id);
        }

        Ok((stages_left, stages_to_cancel))
    }

    /// Retire a stage the replan cancelled. The stage is moved out of
    /// `self.stages` so the job no longer waits on it: `is_successful()`
    /// requires every stage in the map to be Successful, so a cancelled
    /// stage left behind in a non-Successful state would wedge the job.
    /// The id is remembered in `retired_stages` so a late completion from
    /// one of its tasks is discarded as coming from a cancelled attempt.
    fn retire_cancelled_stage(&mut self, stage_id: usize) {
        match self.stages.remove(&stage_id) {
            Some(ExecutionStage::Running(running)) => {
                let inflight = running.running_tasks().len();
                self.retired_stages.insert(stage_id);
                debug!(
                    "Job {} stage {stage_id} retired after AQE replan ({inflight} task(s) still in flight)",
                    self.job_id(),
                );
            }
            Some(stage) => {
                // Resolved/UnResolved stages have no in-flight tasks; retire
                // them the same way. Successful/Failed stages are already
                // terminal and keep their outputs/history.
                if matches!(
                    stage,
                    ExecutionStage::Resolved(_) | ExecutionStage::UnResolved(_)
                ) {
                    self.retired_stages.insert(stage_id);
                    debug!(
                        "Job {} stage {stage_id} dropped after AQE replan",
                        self.job_id(),
                    );
                } else {
                    self.stages.insert(stage_id, stage);
                }
            }
            None => {
                warn!(
                    "Stage {}/{} to be cancelled was not found in the execution graph",
                    self.job_id(),
                    stage_id
                );
            }
        }
    }

    fn find_running_stage_id(&self, black_list: &[usize]) -> Option<usize> {
        self.stages.iter().find_map(|(stage_id, stage)| {
            if black_list.contains(stage_id) {
                None
            } else if let ExecutionStage::Running(stage) = stage {
                if stage.available_tasks() > 0 {
                    Some(*stage_id)
                } else {
                    None
                }
            } else {
                None
            }
        })
    }

    fn prepare_runtime_filters(&mut self, id: usize) {
        let Some(registry) = &mut self.runtime_filters else {
            return;
        };
        let plan = self.stages[&id].plan_arc();
        match registry.prepare(
            id,
            plan.clone(),
            &self.stages,
            &self.session_config,
            self.planner.physical_codec.as_ref(),
        ) {
            Ok(prepared) if !Arc::ptr_eq(&prepared, &plan) => {
                let ExecutionStage::Running(stage) = self.stages.get_mut(&id).unwrap()
                else {
                    unreachable!()
                };
                stage.replace_plan(prepared);
            }
            Ok(_) => {}
            Err(error) => {
                log::warn!(
                    "Runtime filter unavailable for stage {id}; bypassing: {error}"
                );
            }
        }
    }

    fn get_running_stage_id(&mut self, black_list: &[usize]) -> Option<usize> {
        if let Some(id) = self.find_running_stage_id(black_list) {
            self.prepare_runtime_filters(id);
            Some(id)
        } else if self.revive() {
            self.get_running_stage_id(black_list)
        } else {
            None
        }
    }

    /// Counts the loss of an executor as a failure of the tasks running there,
    /// as one of them may be what takes the executors down. Fails if a task, or
    /// its stage, has reached its limit.
    fn count_lost_tasks(
        &mut self,
        executor_id: &str,
    ) -> ballista_core::error::Result<()> {
        for (stage_id, stage) in &mut self.stages {
            let ExecutionStage::Running(stage) = stage else {
                continue;
            };
            let mut lost_tasks = stage.running_tasks();
            lost_tasks.retain(|(_, _, executor)| executor == executor_id);
            if lost_tasks.is_empty() {
                continue;
            }
            for (task_id, ..) in lost_tasks {
                for partition in &stage.task_infos[task_id].global_input_partition_ids {
                    stage.task_failure_numbers[*partition] += 1;
                }
                if stage.task_failure_number(task_id) >= self.task_max_failures {
                    return Err(BallistaError::General(format!(
                        "Task {task_id} in Stage {stage_id} failed {} times, most recent \
                         failure reason: its executor {executor_id} was lost",
                        self.task_max_failures
                    )));
                }
            }

            // If the stage starts over, so does the count of its tasks.
            let starts_over = stage
                .inputs
                .values()
                .flat_map(|input| input.partition_locations.values().flatten())
                .any(|location| location.executor_meta.id == executor_id);
            if !starts_over {
                continue;
            }
            let failed_attempts =
                self.failed_stage_attempts.entry(*stage_id).or_default();
            failed_attempts.insert(stage.stage_attempt_num);
            if failed_attempts.len() >= self.stage_max_failures {
                return Err(BallistaError::General(format!(
                    "Stage {stage_id} has failed {} times, most recent failure reason: \
                     executor {executor_id}, with its input and running tasks, was lost",
                    self.stage_max_failures
                )));
            }
        }
        Ok(())
    }

    fn reset_stages_internal(
        &mut self,
        executor_id: &str,
    ) -> ballista_core::error::Result<(HashSet<usize>, Vec<RunningTaskInfo>)> {
        let job_id = self.job_id.clone();
        let mut reset_running_stage = HashSet::new();
        for (stage_id, stage) in &mut self.stages {
            let inputs = match stage {
                ExecutionStage::UnResolved(stage) => &mut stage.inputs,
                ExecutionStage::Resolved(stage) => &mut stage.inputs,
                ExecutionStage::Running(stage) => {
                    let reset = stage.reset_tasks(executor_id);
                    if reset > 0 {
                        warn!(
                            "Reset {reset} tasks for running job/stage {job_id}/{stage_id} on lost Executor {executor_id}"
                        );
                        reset_running_stage.insert(*stage_id);
                    }
                    &mut stage.inputs
                }
                _ => continue,
            };
            // A task that fails to fetch these later then reports nothing new.
            drop_inputs_on(inputs, executor_id);
        }
        for stage_id in &reset_running_stage {
            self.planner
                .remove_exchange_locations(*stage_id, executor_id);
        }

        let (mut reset_stage, tasks_to_cancel) = self.rerun_lost_output()?;
        reset_stage.extend(reset_running_stage);
        Ok((reset_stage, tasks_to_cancel))
    }

    /// Reruns the output that finished stages have lost and the job still needs,
    /// see [`AdaptivePlanner::lose_output`], and rolls back the stages that have
    /// to wait for it. Returns the ids of all these stages, and the running
    /// tasks to cancel.
    fn rerun_lost_output(
        &mut self,
    ) -> ballista_core::error::Result<(HashSet<usize>, Vec<RunningTaskInfo>)> {
        let mut reset_stage = self.planner.stages_to_rerun();
        for stage_id in &reset_stage {
            let lost_on = self.planner.reopen_stage(*stage_id)?;
            if let Some(ExecutionStage::Successful(stage)) = self.stages.get_mut(stage_id)
            {
                for executor_id in lost_on {
                    let reset = stage.reset_tasks(&executor_id);
                    warn!(
                        "Reset {reset} tasks for successful job/stage {}/{stage_id} on lost Executor {executor_id}",
                        self.job_id
                    );
                }
            }
            self.rerun_successful_stage(*stage_id);
        }

        let mut tasks_to_cancel = vec![];
        for stage_id in self.planner.stages_to_restart() {
            if let Some(tasks) = self.rollback_stage(stage_id)? {
                reset_stage.insert(stage_id);
                tasks_to_cancel.extend(tasks);
            }
        }
        Ok((reset_stage, tasks_to_cancel))
    }

    /// Rolls a launched stage back until the planner launches it again, and
    /// returns its running tasks, to cancel. Returns `None` for a stage that is
    /// rolled back already.
    fn rollback_stage(
        &mut self,
        stage_id: usize,
    ) -> ballista_core::error::Result<Option<Vec<RunningTaskInfo>>> {
        let running_tasks = match self.stages.get(&stage_id) {
            Some(ExecutionStage::Running(stage)) => {
                let previous_tasks = rolled_back_tasks(&stage.task_infos);
                let running_tasks =
                    self.rollback_running_stage(stage_id, HashSet::new())?;
                self.previous_tasks.insert(stage_id, previous_tasks);
                running_tasks
            }
            Some(ExecutionStage::Resolved(_)) => {
                self.rollback_resolved_stage(stage_id)?;
                vec![]
            }
            _ => return Ok(None),
        };
        self.planner.restart_stage(stage_id)?;
        Ok(Some(running_tasks))
    }

    /// Recovers from failed fetches: rolls back `readers`, the stages that
    /// failed to fetch, and reruns `lost_outputs`, each a stage and the executor
    /// its output was on. Returns the running tasks to cancel.
    fn recover_from_fetch_failures(
        &mut self,
        readers: impl IntoIterator<Item = usize>,
        lost_outputs: HashSet<(usize, String)>,
    ) -> ballista_core::error::Result<Vec<RunningTaskInfo>> {
        let mut tasks_to_cancel = vec![];
        for stage_id in readers {
            tasks_to_cancel.extend(self.rollback_stage(stage_id)?.unwrap_or_default());
        }

        for (stage_id, executor_id) in lost_outputs {
            // The output of a stage that is neither has been dropped already.
            match self.stages.get_mut(&stage_id) {
                Some(ExecutionStage::Successful(stage)) => {
                    // Without any, it has been rerun already.
                    if stage.has_output_on(&executor_id) {
                        self.planner.lose_output(stage_id, &executor_id);
                    }
                }
                // It reruns other lost output.
                Some(ExecutionStage::Running(stage)) => {
                    stage.reset_successful_tasks(&executor_id);
                    self.planner
                        .remove_exchange_locations(stage_id, &executor_id);
                }
                _ => {}
            }
        }

        tasks_to_cancel.extend(self.rerun_lost_output()?.1);
        self.launch_runnable_stages()?;
        Ok(tasks_to_cancel)
    }

    /// Clear the stage failure count for this stage if the stage is finally success
    fn clear_stage_failure(&mut self, stage_id: usize) {
        self.failed_stage_attempts.remove(&stage_id);
    }
}

impl ExecutionGraph for AdaptiveExecutionGraph {
    /// A copy of this graph whose planner shares no state with this one's
    /// (see [`AdaptivePlanner::detached`]). A finished job's planner never
    /// plans again, so its copy shares it, as does the copy of a planner that
    /// can't be copied, which is logged.
    fn cloned(&self) -> ExecutionGraphBox {
        let mut copy = self.clone();
        if matches!(
            self.status.status,
            Some(Status::Successful(_) | Status::Failed(_))
        ) {
            return Box::new(copy);
        }
        match self.planner.detached() {
            Ok(planner) => copy.planner = planner,
            Err(error) => warn!(
                "Job {}: the copy of its graph shares its planner's state, as the \
                 planner's plan can't be copied: {error}",
                self.job_id
            ),
        }
        Box::new(copy)
    }

    fn job_id(&self) -> &JobId {
        &self.job_id
    }

    fn job_name(&self) -> &str {
        self.job_name.as_str()
    }

    fn session_id(&self) -> &str {
        self.session_id.as_str()
    }

    fn scheduler_id(&self) -> Option<&str> {
        self.scheduler_id.as_deref()
    }

    fn session_config(&self) -> Arc<SessionConfig> {
        self.session_config.clone()
    }

    fn status(&self) -> &JobStatus {
        &self.status
    }

    fn logical_plan(&self) -> Option<&str> {
        self.logical_plan.as_deref()
    }

    fn physical_plan(&self) -> Arc<dyn ExecutionPlan> {
        self.planner.plan.clone()
    }

    fn start_time(&self) -> u64 {
        self.start_time
    }

    fn end_time(&self) -> u64 {
        self.end_time
    }

    fn completed_stages(&self) -> usize {
        let mut completed_stages = 0;
        for stage in self.stages.values() {
            if let ExecutionStage::Successful(_) = stage {
                completed_stages += 1;
            }
        }
        completed_stages
    }
    /// An ExecutionGraph is successful if all its stages are successful
    fn is_successful(&self) -> bool {
        self.stages
            .values()
            .all(|s| matches!(s, ExecutionStage::Successful(_)))
    }

    /// Revive the execution graph by converting the resolved stages to running stages
    /// If any stages are converted, return true; else false.
    fn revive(&mut self) -> bool {
        let running_stages = self
            .stages
            .values()
            .filter_map(|stage| {
                if let ExecutionStage::Resolved(resolved_stage) = stage {
                    Some(resolved_stage.to_running())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        if running_stages.is_empty() {
            false
        } else {
            for mut running_stage in running_stages {
                if let Some(tasks) = self.previous_tasks.remove(&running_stage.stage_id) {
                    running_stage.task_infos = tasks;
                }
                self.stages.insert(
                    running_stage.stage_id,
                    ExecutionStage::Running(running_stage),
                );
            }
            true
        }
    }

    /// Update task statuses and task metrics in the graph.
    /// This will also push shuffle partitions to their respective shuffle read stages.
    fn update_task_status(
        &mut self,
        executor: &ExecutorMetadata,
        task_statuses: Vec<TaskStatus>,
        max_task_failures: usize,
        max_stage_failures: usize,
    ) -> ballista_core::error::Result<Vec<QueryStageSchedulerEvent>> {
        let job_id = self.job_id().to_owned();
        // The locations this update reports share one copy of the address.
        let endpoint = Arc::new(ExecutorEndpoint::from(executor));

        // First of all, classify the statuses by stages
        let mut job_task_statuses: HashMap<usize, Vec<TaskStatus>> = HashMap::new();
        for task_status in task_statuses {
            let stage_id = task_status.stage_id as usize;
            let stage_task_statuses = job_task_statuses.entry(stage_id).or_default();
            stage_task_statuses.push(task_status);
        }

        // Revive before updating due to some updates not saved
        // It will be refined later
        self.revive();

        // let current_running_stages: HashSet<usize> =
        //     HashSet::from_iter(self.running_stages());

        // Copy the failed stage attempts from self
        let mut failed_stage_attempts: HashMap<usize, HashSet<usize>> = HashMap::new();
        for (stage_id, attempts) in self.failed_stage_attempts.iter() {
            failed_stage_attempts
                .insert(*stage_id, HashSet::from_iter(attempts.iter().copied()));
        }

        let mut successful_stages = HashSet::new();
        let mut failed_stages = HashMap::new();
        let mut rollback_running_stages: HashMap<usize, HashSet<String>> = HashMap::new();
        let mut lost_outputs = HashSet::new();

        // Begin with the stages that wait to run again. A stage that finishes
        // below can launch them, after which their late failures are ignored.
        let mut job_task_statuses: Vec<_> = job_task_statuses.into_iter().collect();
        job_task_statuses.sort_by_key(|(stage_id, _)| {
            !matches!(
                self.stages.get(stage_id),
                Some(ExecutionStage::UnResolved(_))
            )
        });

        for (stage_id, stage_task_statuses) in job_task_statuses {
            if let Some(stage) = self.stages.get_mut(&stage_id) {
                //
                //
                //

                if let ExecutionStage::Running(running_stage) = stage {
                    let mut locations = vec![];
                    for task_status in stage_task_statuses.into_iter() {
                        let task_stage_attempt_num =
                            task_status.stage_attempt_num as usize;
                        if task_stage_attempt_num < running_stage.stage_attempt_num {
                            warn!(
                                "Ignore TaskStatus update with TID {} as it's from Stage {}.{} and there is a more recent stage attempt {}.{} running",
                                task_status.task_id,
                                stage_id,
                                task_stage_attempt_num,
                                stage_id,
                                running_stage.stage_attempt_num
                            );
                            continue;
                        }
                        let task_id = task_status.task_id as usize;
                        let task_identity = format!(
                            "TID {}/{}.{}/{}",
                            job_id, stage_id, task_stage_attempt_num, task_id
                        );

                        if !running_stage.update_task_info(task_id, task_status.clone()) {
                            continue;
                        }

                        let TaskStatus {
                            status,
                            metrics: operator_metrics,
                            ..
                        } = task_status;
                        //
                        // handle task failure
                        //
                        if let Some(task_status::Status::Failed(failed_task)) = status {
                            let failed_reason = failed_task.failed_reason;

                            match failed_reason {
                                Some(FailedReason::FetchPartitionError(
                                    fetch_partition_error,
                                )) => {
                                    let failed_attempts = failed_stage_attempts
                                        .entry(stage_id)
                                        .or_default();
                                    failed_attempts.insert(task_stage_attempt_num);
                                    if failed_attempts.len() < max_stage_failures {
                                        let map_stage_id =
                                            fetch_partition_error.map_stage_id as usize;
                                        let map_partition_id = fetch_partition_error
                                            .map_partition_id
                                            as usize;
                                        let executor_id =
                                            fetch_partition_error.executor_id;

                                        if !failed_stages.is_empty() {
                                            let error_msg = format!(
                                                "Stages was marked failed, ignore FetchPartitionError from task {task_identity}"
                                            );
                                            warn!("{error_msg}");
                                        } else if !external_fetch_failures(
                                            &running_stage.inputs,
                                            &executor_id,
                                            map_stage_id,
                                            map_partition_id,
                                        )
                                        .is_empty()
                                        {
                                            // Cache data is another job's output, which
                                            // this graph cannot rerun or wait for.
                                            let error_msg = format!(
                                                "Stage {stage_id} {CACHE_DATA_LOST} on executor {executor_id}; retry the query"
                                            );
                                            error!("{error_msg}");
                                            failed_stages.insert(stage_id, error_msg);
                                        } else {
                                            warn!(
                                                "Stage {job_id}/{stage_id} failed to fetch partition {map_partition_id} of stage {map_stage_id} from executor {executor_id}; roll it back and rerun what is lost"
                                            );
                                            // If the executor has lost this, it has
                                            // most likely lost all the stage reads.
                                            for lost in drop_inputs_on(
                                                &mut running_stage.inputs,
                                                &executor_id,
                                            ) {
                                                lost_outputs
                                                    .insert((lost, executor_id.clone()));
                                            }
                                            rollback_running_stages
                                                .entry(stage_id)
                                                .or_default()
                                                .insert(executor_id);
                                        }
                                    } else {
                                        let mut error_msg = format!(
                                            "Stage {} has failed {} times, \
                                            most recent failure reason: {:?}",
                                            stage_id,
                                            max_stage_failures,
                                            failed_task.error
                                        );
                                        if !external_fetch_failures(
                                            &running_stage.inputs,
                                            &fetch_partition_error.executor_id,
                                            fetch_partition_error.map_stage_id as usize,
                                            fetch_partition_error.map_partition_id
                                                as usize,
                                        )
                                        .is_empty()
                                        {
                                            error_msg.push_str(&format!(
                                                " ({CACHE_DATA_LOST} on executor {}; retry the query)",
                                                fetch_partition_error.executor_id
                                            ));
                                        }
                                        error!("{error_msg}");
                                        failed_stages.insert(stage_id, error_msg);
                                    }
                                }
                                Some(FailedReason::ExecutionError(_)) => {
                                    failed_stages.insert(stage_id, failed_task.error);
                                }
                                Some(_) => {
                                    if failed_task.retryable
                                        && failed_task.count_to_failures
                                    {
                                        if running_stage.task_failure_number(task_id)
                                            < max_task_failures
                                        {
                                            // TODO add new struct to track all the failed task infos
                                            // The failure TaskInfo is ignored and set to None here
                                            running_stage.reset_task_info(task_id);
                                        } else {
                                            let error_msg = format!(
                                                "Task {} in Stage {} failed {} times, fail the stage, most recent failure reason: {:?}",
                                                task_id,
                                                stage_id,
                                                max_task_failures,
                                                failed_task.error
                                            );
                                            error!("{error_msg}");
                                            failed_stages.insert(stage_id, error_msg);
                                        }
                                    } else if failed_task.retryable {
                                        // TODO add new struct to track all the failed task infos
                                        // The failure TaskInfo is ignored and set to None here
                                        running_stage.reset_task_info(task_id);
                                    }
                                }
                                None => {
                                    let error_msg = format!(
                                        "Task {task_id} in Stage {stage_id} failed with unknown failure reasons, fail the stage"
                                    );
                                    error!("{error_msg}");
                                    failed_stages.insert(stage_id, error_msg);
                                }
                            }
                        }
                        //
                        // handle successful task
                        //
                        else if let Some(task_status::Status::Successful(
                            successful_task,
                        )) = status
                        {
                            // Metrics only feed the plan display and the REST
                            // API. A task whose metrics can't be merged still
                            // succeeded, and failing here would drop its status
                            // and leave the stage, and the job, unfinished.
                            if let Err(e) = running_stage
                                .update_task_metrics(task_id, operator_metrics)
                            {
                                running_stage.log_skipped_metrics(&job_id, task_id, &e);
                            }

                            let ballista_core::serde::protobuf::SuccessfulTask {
                                partitions,
                                runtime_stats,
                                window_state,
                                ..
                            } = successful_task;
                            debug!(
                                "append_runtime_stats_reports: job={} stage={} task={} report_count={}",
                                job_id,
                                stage_id,
                                task_id,
                                runtime_stats.len(),
                            );
                            running_stage
                                .append_runtime_stats_reports(task_id, runtime_stats);
                            running_stage
                                .append_window_state_reports(task_id, window_state);

                            locations.append(
                                &mut crate::state::execution_graph::partition_to_location(
                                    &job_id, task_id, stage_id, &endpoint, partitions,
                                ),
                            );
                        } else {
                            warn!(
                                "The task {task_identity}'s status is invalid for updating"
                            );
                        }
                    }

                    //
                    // all task updates have been handled
                    //

                    let is_final_successful = running_stage.is_successful();

                    if is_final_successful {
                        successful_stages.insert(stage_id);
                        // if this stage is final successful, we want to combine
                        // the stage metrics to plan's metric set and print out the plan
                        if let Some(stage_metrics) = running_stage.stage_metrics.as_ref()
                        {
                            print_stage_metrics(
                                &job_id,
                                stage_id,
                                running_stage.plan.as_ref(),
                                stage_metrics,
                            );
                        }
                        ballista_core::execution_plans::log_merged_runtime_stats(
                            job_id.as_str(),
                            stage_id,
                            &running_stage.runtime_stats_reports,
                        );
                    }
                    let stages_to_cancel = self.update_stage_progress(
                        stage_id,
                        is_final_successful,
                        locations,
                    )?;

                    if !stages_to_cancel.is_empty() {
                        debug!(
                            "retired stages after AQE replan for job {}: {:?}",
                            job_id, stages_to_cancel
                        );
                    }
                } else if let ExecutionStage::UnResolved(unresolved_stage) = stage {
                    for task_status in stage_task_statuses {
                        let task_stage_attempt_num =
                            task_status.stage_attempt_num as usize;
                        let task_identity = format!(
                            "TID {}/{}.{}/{}",
                            job_id, stage_id, task_stage_attempt_num, task_status.task_id
                        );
                        let mut should_ignore = true;
                        // The tasks of the attempt that was rolled back fail one
                        // by one, and each may miss other output.
                        if let Some(task_status::Status::Failed(failed_task)) =
                            task_status.status
                            && unresolved_stage.stage_attempt_num
                                == task_stage_attempt_num + 1
                        {
                            match failed_task.failed_reason {
                                Some(FailedReason::ExecutionError(_)) => {
                                    should_ignore = false;
                                    failed_stages.insert(stage_id, failed_task.error);
                                }
                                Some(FailedReason::FetchPartitionError(
                                    fetch_partition_error,
                                )) => {
                                    // None if an earlier failure dropped them.
                                    let executor_id = fetch_partition_error.executor_id;
                                    for lost in drop_inputs_on(
                                        &mut unresolved_stage.inputs,
                                        &executor_id,
                                    ) {
                                        should_ignore = false;
                                        warn!(
                                            "Rerun the output of stage {job_id}/{lost} on executor {executor_id}, from which task {task_identity} failed to fetch before its stage was rolled back"
                                        );
                                        lost_outputs.insert((lost, executor_id.clone()));
                                    }
                                }
                                _ => {}
                            }
                        }
                        if should_ignore {
                            warn!(
                                "Ignore TaskStatus update of task {task_identity} as its stage was rolled back"
                            );
                        }
                    }
                } else {
                    warn!(
                        "Stage {}/{} is not in running when updating the status of tasks {:?}",
                        job_id,
                        stage_id,
                        stage_task_statuses
                            .into_iter()
                            .map(|task_status| task_status.task_id)
                            .collect::<Vec<_>>(),
                    );
                }
            } else if self.retired_stages.contains(&stage_id) {
                // The stage was retired after an AQE replan made it
                // redundant, so a late status from one of its tasks is
                // stale: discard it instead of failing the whole update
                // (which would wedge the job).
                warn!(
                    "Stage {}/{} was retired by an AQE replan; ignoring late status for task(s) {:?}",
                    job_id,
                    stage_id,
                    stage_task_statuses
                        .iter()
                        .map(|task_status| task_status.task_id)
                        .collect::<Vec<_>>(),
                );
            } else {
                return Err(BallistaError::Internal(format!(
                    "Invalid stage ID {stage_id} for job {job_id}"
                )));
            }
        }

        // Update failed stage attempts back to self
        for (stage_id, attempts) in failed_stage_attempts.iter() {
            self.failed_stage_attempts
                .insert(*stage_id, HashSet::from_iter(attempts.iter().copied()));
        }

        self.processing_stages_update(
            UpdatedStages {
                resolved_stages: Default::default(),
                successful_stages,
                failed_stages,
                rollback_running_stages,
                resubmit_successful_stages: Default::default(),
            },
            lost_outputs,
        )
    }

    /// Return all the currently running stage ids
    fn running_stages(&self) -> Vec<usize> {
        self.stages
            .iter()
            .filter_map(|(stage_id, stage)| {
                if let ExecutionStage::Running(_running) = stage {
                    Some(*stage_id)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    }

    /// Return all currently running tasks along with the executor ID on which they are assigned
    fn running_tasks(&self) -> Vec<RunningTaskInfo> {
        self.stages
            .values()
            .flat_map(|stage| {
                if let ExecutionStage::Running(stage) = stage {
                    stage
                        .running_tasks()
                        .into_iter()
                        .map(|(task_id, stage_id, executor_id)| RunningTaskInfo {
                            task_id,
                            job_id: self.job_id.clone(),
                            stage_id,
                            executor_id,
                        })
                        .collect::<Vec<RunningTaskInfo>>()
                } else {
                    vec![]
                }
            })
            .collect::<Vec<RunningTaskInfo>>()
    }

    /// Total number of tasks in this plan that are ready for scheduling
    fn available_tasks(&self) -> usize {
        self.stages
            .values()
            .map(|stage| {
                if let ExecutionStage::Running(stage) = stage {
                    stage.available_tasks()
                } else {
                    0
                }
            })
            .sum()
    }

    fn fetch_running_stage(&mut self, black_list: &[usize]) -> Option<&mut RunningStage> {
        if matches!(
            self.status,
            JobStatus {
                status: Some(job_status::Status::Failed(_)),
                ..
            }
        ) {
            debug!("Call fetch_runnable_stage on failed Job");
            return None;
        }

        let running_stage_id = self.get_running_stage_id(black_list);
        if let Some(running_stage_id) = running_stage_id {
            if let Some(ExecutionStage::Running(running_stage)) =
                self.stages.get_mut(&running_stage_id)
            {
                Some(running_stage)
            } else {
                warn!("Fail to find running stage with id {running_stage_id}");
                None
            }
        } else {
            None
        }
    }

    fn update_status(&mut self, status: JobStatus) {
        self.status = status;
    }

    fn output_locations(&self) -> Vec<PartitionLocation> {
        self.output_locations.clone()
    }

    /// The default implementation treats a stage with no `output_links` as
    /// final. Adaptive stages are created without output links, so it would
    /// report every stage as final. Here a stage is final when the job's
    /// `output_locations` point at it, so nothing is reported until those are
    /// set.
    fn final_stage_ids(&self) -> HashSet<usize> {
        self.output_locations
            .iter()
            .map(|location| location.partition_id.stage_id)
            .collect()
    }

    /// Until the final stage is known, nothing is reported, so a final stage
    /// is never returned.
    fn intermediate_stage_ids(&self) -> Vec<u32> {
        let final_stage_ids = self.final_stage_ids();
        if final_stage_ids.is_empty() {
            return vec![];
        }
        self.stages
            .keys()
            .filter(|stage_id| !final_stage_ids.contains(stage_id))
            .map(|stage_id| *stage_id as u32)
            .collect()
    }

    /// Reset running and successful stages on a given executor
    /// This will first check the unresolved/resolved/running stages and reset the running tasks and successful tasks.
    /// Then it will check the successful stage and whether there are running parent stages need to read shuffle from it.
    /// If yes, reset the successful tasks and roll back the resolved shuffle recursively.
    ///
    /// Returns the reset stage ids and running tasks should be killed
    fn reset_stages_on_lost_executor(
        &mut self,
        executor_id: &str,
    ) -> ballista_core::error::Result<(HashSet<usize>, Vec<RunningTaskInfo>)> {
        // Fail before anything is rolled back, for all the job's running tasks
        // to be cancelled.
        self.count_lost_tasks(executor_id)?;
        for (stage_id, stage) in &self.stages {
            if let ExecutionStage::Successful(stage) = stage
                && stage.has_output_on(executor_id)
            {
                self.planner.lose_output(*stage_id, executor_id);
            }
        }
        // Cache data is another job's output, which this job cannot rerun.
        let reruns_need_cache_data = || {
            self.planner.stages_to_rerun().iter().any(|stage_id| {
                matches!(
                    self.stages.get(stage_id),
                    Some(ExecutionStage::Successful(stage))
                        if reads_external_data_on(&stage.inputs, executor_id)
                )
            })
        };
        if self.reads_external_data_on(executor_id) || reruns_need_cache_data() {
            return Err(BallistaError::General(format!(
                "a stage {CACHE_DATA_LOST} on executor {executor_id}; retry the query"
            )));
        }

        let (reset, tasks_to_cancel) = self.reset_stages_internal(executor_id)?;
        if !reset.is_empty() {
            self.launch_runnable_stages()?;
        }
        Ok((reset, tasks_to_cancel))
    }

    fn reset_unlaunched_task(
        &mut self,
        task: &crate::state::execution_graph::TaskDescription,
        executor_id: &str,
    ) -> bool {
        crate::state::execution_graph::reset_unlaunched_task_in_stages(
            &mut self.stages,
            task,
            executor_id,
        )
    }

    /// Convert unresolved stage to be resolved
    fn resolve_stage(&mut self, stage_id: usize) -> ballista_core::error::Result<bool> {
        if let Some(ExecutionStage::UnResolved(stage)) = self.stages.get(&stage_id) {
            let resolved_stage = stage.to_resolved(self.session_config.options())?;
            self.stages
                .insert(stage_id, ExecutionStage::Resolved(resolved_stage));
            Ok(true)
        } else {
            warn!(
                "Fail to find a unresolved stage {}/{} to resolve",
                self.job_id(),
                stage_id
            );
            Ok(false)
        }
    }

    /// Convert running stage to be successful
    fn succeed_stage(&mut self, stage_id: usize) -> bool {
        if let Some(ExecutionStage::Running(stage)) = self.stages.remove(&stage_id) {
            self.stages
                .insert(stage_id, ExecutionStage::Successful(stage.to_successful()));
            self.clear_stage_failure(stage_id);
            true
        } else {
            warn!(
                "Fail to find a running stage {}/{} to make it success",
                self.job_id(),
                stage_id
            );
            false
        }
    }

    /// Convert running stage to be failed
    fn fail_stage(&mut self, stage_id: usize, err_msg: String) -> bool {
        if let Some(ExecutionStage::Running(stage)) = self.stages.remove(&stage_id) {
            self.stages
                .insert(stage_id, ExecutionStage::Failed(stage.to_failed(err_msg)));
            true
        } else {
            info!(
                "Fail to find a running stage {}/{} to fail",
                self.job_id(),
                stage_id
            );
            false
        }
    }

    /// Convert running stage to be unresolved,
    /// Returns a Vec of RunningTaskInfo for running tasks in this stage.
    fn rollback_running_stage(
        &mut self,
        stage_id: usize,
        failure_reasons: HashSet<String>,
    ) -> ballista_core::error::Result<Vec<RunningTaskInfo>> {
        if let Some(ExecutionStage::Running(stage)) = self.stages.get(&stage_id) {
            let running_tasks = stage
                .running_tasks()
                .into_iter()
                .map(|(task_id, stage_id, executor_id)| RunningTaskInfo {
                    task_id,
                    job_id: self.job_id.clone(),
                    stage_id,
                    executor_id,
                })
                .collect();
            let unresolved_stage = stage.to_unresolved(failure_reasons)?;
            self.stages
                .insert(stage_id, ExecutionStage::UnResolved(unresolved_stage));
            Ok(running_tasks)
        } else {
            warn!(
                "Fail to find a running stage {}/{} to rollback",
                self.job_id(),
                stage_id
            );
            Ok(vec![])
        }
    }

    /// Convert resolved stage to be unresolved
    fn rollback_resolved_stage(
        &mut self,
        stage_id: usize,
    ) -> ballista_core::error::Result<bool> {
        if let Some(ExecutionStage::Resolved(stage)) = self.stages.get(&stage_id) {
            let unresolved_stage = stage.to_unresolved()?;
            self.stages
                .insert(stage_id, ExecutionStage::UnResolved(unresolved_stage));
            Ok(true)
        } else {
            warn!(
                "Fail to find a resolved stage {}/{} to rollback",
                self.job_id(),
                stage_id
            );
            Ok(false)
        }
    }

    /// Convert successful stage to be running. The planner has to know about
    /// it too, see [AdaptivePlanner::reopen_stage].
    fn rerun_successful_stage(&mut self, stage_id: usize) -> bool {
        if let Some(ExecutionStage::Successful(stage)) = self.stages.remove(&stage_id) {
            self.stages
                .insert(stage_id, ExecutionStage::Running(stage.to_running()));
            true
        } else {
            warn!(
                "Fail to find a successful stage {}/{} to rerun",
                self.job_id(),
                stage_id
            );
            false
        }
    }

    /// fail job with error message
    fn fail_job(&mut self, error: String) {
        self.end_time = timestamp_millis();

        self.status = JobStatus {
            job_id: self.job_id.clone().into(),
            job_name: self.job_name.clone(),
            status: Some(Status::Failed(FailedJob {
                error,
                queued_at: self.queued_at,
                started_at: self.start_time,
                ended_at: self.end_time,
            })),
        };
    }

    /// Mark the job success
    fn succeed_job(&mut self) -> ballista_core::error::Result<()> {
        if !self.is_successful() {
            return Err(BallistaError::Internal(format!(
                "Attempt to finalize an incomplete job {}",
                self.job_id()
            )));
        }

        let partition_location = self
            .output_locations()
            .into_iter()
            .map(|l| l.try_into())
            .collect::<ballista_core::error::Result<Vec<_>>>()?;

        self.end_time = timestamp_millis();

        self.status = JobStatus {
            job_id: self.job_id.clone().into(),
            job_name: self.job_name.clone(),
            status: Some(job_status::Status::Successful(SuccessfulJob {
                partition_location,

                queued_at: self.queued_at,
                started_at: self.start_time,
                ended_at: self.end_time,
                pipelined_output_locations: vec![],
            })),
        };

        Ok(())
    }

    fn stages(&self) -> &HashMap<usize, ExecutionStage> {
        &self.stages
    }

    fn stage_count(&self) -> usize {
        self.stages.len()
    }

    /// Get next task that can be assigned to the given executor.
    /// This method should only be called when the resulting task is immediately
    /// being launched as the status will be set to Running and it will not be
    /// available to the scheduler.
    /// If the task is not launched the status must be reset to allow the task to
    /// be scheduled elsewhere.
    #[cfg(test)]
    fn pop_next_task(
        &mut self,
        executor_id: &str,
    ) -> ballista_core::error::Result<Option<super::execution_graph::TaskDescription>>
    {
        if matches!(
            self.status,
            JobStatus {
                status: Some(job_status::Status::Failed(_)),
                ..
            }
        ) {
            warn!("Call pop_next_task on failed Job");
            return Ok(None);
        }

        let job_id = self.job_id.clone();
        let session_id = self.session_id.clone();

        let ready_id = crate::state::execution_graph::lowest_ready_stage_id(&self.stages);
        if let Some(id) = ready_id {
            self.prepare_runtime_filters(id);
        }
        let mut next_task = ready_id.and_then(|id| self.stages.get_mut(&id).map(|stage| (id, stage))).map(|(stage_id, stage)| {
            if let ExecutionStage::Running(stage) = stage {
                // pop_next_task hands out a single-partition task — the
                // bind path sized to `exec.vcores` lives in cluster/mod.rs.
                let input_partition_ids = stage.pending.next_slice(1);
                if input_partition_ids.is_empty() {
                    return Err(BallistaError::Internal(format!(
                        "Error getting next task for job {job_id}: Stage {stage_id} is ready but has no pending tasks"
                    )));
                }
                let vcores_consumed = input_partition_ids.len() as u32;
                Ok(stage.append_task(
                    &session_id,
                    &job_id,
                    executor_id,
                    input_partition_ids,
                    vcores_consumed,
                ))
            } else {
                Err(BallistaError::General(format!("Stage {stage_id} is not a running stage")))
            }
        }).transpose()?;

        // If no available tasks found in the running stage,
        // try to find a resolved stage and convert it to the running stage
        if next_task.is_none() {
            if self.revive() {
                next_task = self.pop_next_task(executor_id)?;
            } else {
                next_task = None;
            }
        }

        Ok(next_task)
    }
}

/// What is left of the tasks of a stage once it is rolled back: none of them
/// has output that anyone reads.
fn rolled_back_tasks(tasks: &[TaskInfo]) -> Vec<TaskInfo> {
    tasks
        .iter()
        .cloned()
        .map(|mut task| {
            if !matches!(task.task_status, task_status::Status::Failed(_)) {
                task.task_status = task_status::Status::Failed(FailedTask {
                    error: "Task failed due to its stage being rolled back".to_string(),
                    retryable: true,
                    count_to_failures: false,
                    failed_reason: Some(FailedReason::ResultLost(ResultLost {})),
                });
            }
            task
        })
        .collect()
}

/// Drops all of `inputs` that is on `executor_id`, and returns the stages it is
/// from. Leaves cache data, which no stage of this job can rerun.
fn drop_inputs_on(
    inputs: &mut HashMap<usize, StageOutput>,
    executor_id: &str,
) -> Vec<usize> {
    let mut dropped = vec![];
    for (stage_id, input) in inputs {
        if is_external_stage_id(*stage_id) {
            continue;
        }
        let mut found = false;
        for locations in input.partition_locations.values_mut() {
            let before = locations.len();
            locations.retain(|location| location.executor_meta.id != executor_id);
            found |= locations.len() < before;
        }
        if found {
            input.complete = false;
            dropped.push(*stage_id);
        }
    }
    dropped
}

/// Find the halos of the downstream `RangeFilterExec` planted directly on
/// the boundary `ExchangeExec` produced by `producer_stage_id`. A
/// range-repartition boundary always has a consuming RFE — the writer
/// produces straddler duplicates that only the reader-side filter can
/// trim — so absence is a shape bug, not a runtime default.
///
/// Boundaries are disambiguated by `ExchangeExec::stage_id()` (the id
/// of the stage that produces to the exchange), not by routing
/// expression: two range-repartition stages could share the same
/// `Column(name, index)` shape after independent projections, so
/// `PhysicalExpr::eq` isn't unique across stages. The producer stage id
/// is.
///
/// The rule may plant multiple RFEs (e.g. wide directly on the boundary
/// and narrow above the window operator). Only the one whose immediate
/// child is the boundary `ExchangeExec` describes the reader-visible
/// halo band and matters for straddler routing.
///
/// # Arguments
///
/// * `full_plan` — the AdaptivePlanner's current plan tree; the walker
///   descends the whole tree looking for the RFE on this boundary.
/// * `producer_stage_id` — the id of the completing upstream stage;
///   matches `ExchangeExec::stage_id()` on the boundary exchange.
fn downstream_halos(
    full_plan: &Arc<dyn ExecutionPlan>,
    producer_stage_id: usize,
) -> datafusion::common::Result<(ScalarValue, ScalarValue)> {
    let mut result: Option<(ScalarValue, ScalarValue)> = None;
    full_plan.apply(|node| {
        let Some(rf) = node.downcast_ref::<RangeFilterExec>() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let children = rf.children();
        let [child] = children.as_slice() else {
            return datafusion::common::internal_err!(
                "RangeFilterExec must have exactly 1 child, got {}",
                children.len()
            );
        };
        // RFE above the window op (narrow, halo=[0,0]) has a
        // `PartitionedBoundedWindowAggExec` child, not the boundary
        // exchange — keep looking for the wide RFE below.
        let Some(exchange) = child.downcast_ref::<ExchangeExec>() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        if exchange.stage_id() != Some(producer_stage_id) {
            return Ok(TreeNodeRecursion::Continue);
        }
        result = Some((rf.halo_lo().clone(), rf.halo_hi().clone()));
        Ok(TreeNodeRecursion::Stop)
    })?;
    result.ok_or_else(|| {
        datafusion::common::DataFusionError::Internal(format!(
            "range-repartition boundary for producer stage {producer_stage_id} has \
             no consuming RangeFilterExec — straddler files would corrupt \
             downstream partial aggregates. Check the rule that planted this ORRE."
        ))
    })
}

/// Descend the single-child spine below a `PrefixMergeExec` to its
/// state-sync `ExchangeExec` and return that boundary's stage id.
///
/// `None` when the boundary has no stage id yet (the upstream stage has not
/// been assigned one), or when the spine forks before reaching it — a
/// prefix merge only pairs with a single upstream stage.
fn descend_to_boundary_stage_id(start: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let mut node = Arc::clone(start);
    loop {
        if let Some(exchange) = node.downcast_ref::<ExchangeExec>() {
            return exchange.stage_id();
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return None;
        };
        node = Arc::clone(*child);
    }
}

/// Find the window operator below a `PrefixMergeExec` and return its window
/// expressions, which the reported state is indexed against.
///
/// Walks the whole subtree rather than the spine: the operator sits below the
/// state-sync boundary, whose input subtree the exchange retains even once
/// resolved.
fn descend_to_window_expr(
    start: &Arc<dyn ExecutionPlan>,
) -> Option<Vec<Arc<dyn WindowExpr>>> {
    let mut found = None;
    start
        .apply(|node| {
            if let Some(op) = node.downcast_ref::<PartitionedBoundedWindowAggExec>() {
                found = Some(op.window_expr().to_vec());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .ok()?;
    found
}
