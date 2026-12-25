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

use std::collections::{HashMap, HashSet};
use std::convert::TryInto;
use std::fmt::{Debug, Formatter};
use std::iter::FromIterator;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanVisitor, accept};
use datafusion::prelude::SessionConfig;
use log::{debug, error, info, warn};

use ballista_core::JobId;
use ballista_core::error::{BallistaError, Result};
use ballista_core::execution_plans::{
    PipelinedShuffleWriterExec, RangeShuffleWriterExec, ShuffleWriter, ShuffleWriterExec,
    SortShuffleWriterExec, UnresolvedShuffleExec,
};
use ballista_core::serde::protobuf::failed_task::FailedReason;
use ballista_core::serde::protobuf::job_status::Status;
use ballista_core::serde::protobuf::{FailedJob, ShuffleWritePartition, job_status};
use ballista_core::serde::protobuf::{
    FailedTask, JobStatus, ResultLost, RunningJob, SuccessfulJob, SuccessfulTask,
    TaskStatus,
};
use ballista_core::serde::protobuf::{RunningTask, task_status};
use ballista_core::serde::scheduler::{
    ExecutorEndpoint, ExecutorMetadata, PartitionId, PartitionLocation, PartitionStats,
    TaskKey,
};

use crate::display::print_stage_metrics;
use crate::planner::DistributedPlanner;
use crate::scheduler_server::event::QueryStageSchedulerEvent;
use crate::scheduler_server::timestamp_millis;
use ballista_core::execution_plans::log_merged_runtime_stats;

use crate::cache::CACHE_DATA_LOST;
use crate::cache::is_external_stage_id;
pub(crate) use crate::state::execution_stage::{
    ExecutionStage, ResolvedStage, StageOutput, TaskInfo, UnresolvedStage,
};
use crate::state::execution_stage::{
    RunningStage, external_fetch_failures, external_inputs, external_reader_partitions,
    fold_external_locations, reads_external_data_on,
};
use crate::state::pipelined_graph::PipelinedExecutionGraph;
use crate::state::task_manager::UpdatedStages;

/// Boxed [ExecutionGraph]
pub type ExecutionGraphBox = Box<dyn ExecutionGraph + Send + Sync>;

/// Represents the DAG for a distributed query plan.
///
/// A distributed query plan consists of a set of stages which must be executed sequentially.
///
/// Each stage consists of a set of partitions which can be executed in parallel, where each partition
/// represents a `Task`, which is the basic unit of scheduling in Ballista.
///
/// As an example, consider a SQL query which performs a simple aggregation:
///
/// `SELECT id, SUM(gmv) FROM some_table GROUP BY id`
///
/// This will produce a DataFusion execution plan that looks something like
///
/// ```text
///   CoalesceBatchesExec: target_batch_size=4096
///     RepartitionExec: partitioning=Hash([Column { name: "id", index: 0 }], 4)
///       AggregateExec: mode=Partial, gby=[id\@0 as id], aggr=[SUM(some_table.gmv)]
///         TableScan: some_table
/// ```
///
/// The Ballista `DistributedPlanner` will turn this into a distributed plan by creating a shuffle
/// boundary (called a "Stage") whenever the underlying plan needs to perform a repartition.
/// In this case we end up with a distributed plan with two stages:
///
/// ```text
/// ExecutionGraph[job_id=job, session_id=session, available_tasks=1, complete=false]
/// =========UnResolvedStage[id=2, children=1]=========
/// Inputs{1: StageOutput { partition_locations: {}, complete: false }}
/// ShuffleWriterExec: None
///   AggregateExec: mode=FinalPartitioned, gby=[id\@0 as id], aggr=[SUM(?table?.gmv)]
///     CoalesceBatchesExec: target_batch_size=4096
///       UnresolvedShuffleExec
/// =========ResolvedStage[id=1, partitions=1]=========
/// ShuffleWriterExec: Some(Hash([Column { name: "id", index: 0 }], 4))
///   AggregateExec: mode=Partial, gby=[id\@0 as id], aggr=[SUM(?table?.gmv)]
///     TableScan: some_table
/// ```
///
/// The DAG structure of this `ExecutionGraph` is encoded in the stages. Each stage's `input` field
/// will indicate which stages it depends on, and each stage's `output_links` will indicate which
/// stage it needs to publish its output to.
///
/// If a stage has `output_links` is empty then it is the final stage in this query, and it should
/// publish its outputs to the `ExecutionGraph`s `output_locations` representing the final query results.
pub trait ExecutionGraph: Debug {
    /// Returns the job ID for this execution graph.
    fn job_id(&self) -> &JobId;

    /// Returns the job name for this execution graph.
    fn job_name(&self) -> &str;

    /// Returns the session ID associated with this job.
    fn session_id(&self) -> &str;

    /// Returns the scheduler that accepted and planned this job, if known.
    fn scheduler_id(&self) -> Option<&str>;

    /// Returns the session config associated with this job.
    fn session_config(&self) -> Arc<SessionConfig>;

    /// Returns the current status of the job.
    fn status(&self) -> &JobStatus;

    /// Returns the logical plan as a string, if captured at submission time.
    fn logical_plan(&self) -> Option<&str>;

    /// Returns the physical plan as a string, if captured at submission time.
    fn physical_plan(&self) -> Arc<dyn ExecutionPlan>;

    /// Returns the timestamp when this job started execution.
    fn start_time(&self) -> u64;

    /// Returns the timestamp when this job started execution.
    fn end_time(&self) -> u64;

    /// Number of completed stages
    fn completed_stages(&self) -> usize;

    /// An ExecutionGraph is successful if all its stages are successful
    fn is_successful(&self) -> bool;

    /// Revive the execution graph by converting the resolved stages to running stages
    /// If any stages are converted, return true; else false.
    fn revive(&mut self) -> bool;

    /// Update task statuses and task metrics in the graph.
    /// This will also push shuffle partitions to their respective shuffle read stages.
    fn update_task_status(
        &mut self,
        executor: &ExecutorMetadata,
        task_statuses: Vec<TaskStatus>,
        max_task_failures: usize,
        max_stage_failures: usize,
    ) -> Result<Vec<QueryStageSchedulerEvent>>;

    /// Returns all the currently running stage IDs.
    fn running_stages(&self) -> Vec<usize>;

    /// Returns all currently running tasks along with the executor ID on which they are assigned.
    fn running_tasks(&self) -> Vec<RunningTaskInfo>;

    /// Returns the total number of tasks in this plan that are ready for scheduling.
    fn available_tasks(&self) -> usize;

    /// Fetches a running stage that has available tasks, excluding stages in the blacklist.
    ///
    /// Returns a mutable reference to the running stage if a suitable
    /// stage is found. task_id is assigned per-stage as
    /// `task_infos.len()` at bind time (see `RunningStage::append_task`),
    /// so no external generator is needed.
    fn fetch_running_stage(&mut self, black_list: &[usize]) -> Option<&mut RunningStage>;

    /// Updates the job status.
    fn update_status(&mut self, status: JobStatus);

    /// Returns the output partition locations for the final stage results.
    fn output_locations(&self) -> Vec<PartitionLocation>;

    /// Reset running and successful stages on a given executor
    /// This will first check the unresolved/resolved/running stages and reset the running tasks and successful tasks.
    /// Then it will check the successful stage and whether there are running parent stages need to read shuffle from it.
    /// If yes, reset the successful tasks and roll back the resolved shuffle recursively.
    ///
    /// Returns the reset stage ids and running tasks should be killed
    fn reset_stages_on_lost_executor(
        &mut self,
        executor_id: &str,
    ) -> Result<(HashSet<usize>, Vec<RunningTaskInfo>)>;

    /// Return a bound-but-never-launched task to pending.
    ///
    /// Used when `launch_tasks` cannot dispatch a batch (e.g. a transient
    /// executor-metadata miss) so the partitions are not left stranded as
    /// `Running` with no status updates ever arriving. See #2691.
    ///
    /// Only resets the slot when `task` still belongs to the current stage
    /// attempt and the slot is `Running` on `executor_id`. Task ids restart
    /// after a rollback, so a late reset must never touch a slot that was
    /// re-bound in a newer attempt or launched on another executor.
    ///
    /// Returns `true` when the task was reset.
    ///
    /// The default implementation resets nothing and returns `false`, so
    /// existing out-of-tree implementations keep compiling.
    fn reset_unlaunched_task(
        &mut self,
        _task: &TaskDescription,
        _executor_id: &str,
    ) -> bool {
        false
    }

    /// Whether a stage that has not finished reads cache data (an external
    /// input) held on `executor_id`. The graph cannot re-run another job's
    /// output, so losing it fails the job.
    fn reads_external_data_on(&self, executor_id: &str) -> bool {
        self.stages().values().any(|stage| match stage {
            ExecutionStage::UnResolved(stage) => {
                reads_external_data_on(&stage.inputs, executor_id)
            }
            ExecutionStage::Resolved(stage) => {
                reads_external_data_on(&stage.inputs, executor_id)
            }
            ExecutionStage::Running(stage) => {
                reads_external_data_on(&stage.inputs, executor_id)
            }
            _ => false,
        })
    }

    /// The external (cache) inputs stages wait for: lost, and not provided
    /// again yet, sorted.
    fn waiting_external_inputs(&self) -> Vec<usize> {
        let mut waiting: Vec<usize> = waiting_external_inputs(self.stages()).collect();
        waiting.sort_unstable();
        waiting.dedup();
        waiting
    }

    /// Whether the graph resumes after losing an external input, once
    /// [`resolve_external_input`](Self::resolve_external_input) provides it
    /// again. Otherwise losing one fails the job.
    fn recovers_external_inputs(&self) -> bool {
        false
    }

    /// Provides lost external input `input_id` again, at `locations` (by
    /// partition), and resolves the stages it completes.
    fn resolve_external_input(
        &mut self,
        input_id: usize,
        _locations: Vec<Vec<PartitionLocation>>,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
        Err(BallistaError::General(format!(
            "job {} cannot resume after losing external input {input_id}",
            self.job_id()
        )))
    }

    /// Converts an unresolved stage to resolved state.
    ///
    /// Returns true if the stage was successfully resolved, false if the stage
    /// was not found or not in unresolved state.
    fn resolve_stage(&mut self, stage_id: usize) -> Result<bool>;

    /// Converts a running stage to successful state.
    ///
    /// Returns true if the stage was successfully marked as complete.
    fn succeed_stage(&mut self, stage_id: usize) -> bool;

    /// Converts a running stage to failed state with the given error message.
    ///
    /// Returns true if the stage was found and marked as failed.
    fn fail_stage(&mut self, stage_id: usize, err_msg: String) -> bool;

    /// Convert running stage to be unresolved,
    /// Returns a Vec of RunningTaskInfo for running tasks in this stage.
    fn rollback_running_stage(
        &mut self,
        stage_id: usize,
        failure_reasons: HashSet<String>,
    ) -> Result<Vec<RunningTaskInfo>>;

    /// Convert resolved stage to be unresolved
    fn rollback_resolved_stage(&mut self, stage_id: usize) -> Result<bool>;

    /// Converts a successful stage back to running state for re-execution.
    ///
    /// This is used when some outputs from the stage have been lost and tasks
    /// need to be re-run.
    fn rerun_successful_stage(&mut self, stage_id: usize) -> bool;

    /// fail job with error message
    fn fail_job(&mut self, error: String);

    /// Abort a running job: fail it, transition every running stage to Failed,
    /// and return the in-flight tasks that should be cancelled. Used for both the
    /// failure and cancellation teardown paths.
    fn abort_running(&mut self, error: String) -> Vec<RunningTaskInfo> {
        let running_tasks = self.running_tasks();
        self.fail_job(error.clone());
        for stage_id in self.running_stages() {
            self.fail_stage(stage_id, error.clone());
        }
        running_tasks
    }

    /// Marks the job as successfully completed.
    ///
    /// This should only be called after all stages have completed successfully.
    /// Returns an error if the job is not in a successful state.
    fn succeed_job(&mut self) -> Result<()>;

    /// Exposes executions stages and stage id's
    fn stages(&self) -> &HashMap<usize, ExecutionStage>;

    /// Stage ids of the final stage(s), whose output is the job's result —
    /// those whose `output_links` is empty.
    fn final_stage_ids(&self) -> HashSet<usize> {
        self.stages()
            .iter()
            .filter(|(_, stage)| stage.output_links().is_empty())
            .map(|(stage_id, _)| *stage_id)
            .collect()
    }

    /// Stage ids of all non-final (intermediate) stages — those whose
    /// `output_links` is non-empty. The final stage(s) are excluded.
    fn intermediate_stage_ids(&self) -> Vec<u32> {
        self.stages()
            .iter()
            .filter(|(_, stage)| !stage.output_links().is_empty())
            .map(|(stage_id, _)| *stage_id as u32)
            .collect()
    }

    /// Vcores a task consumed from the executor's budget at bind time.
    /// Usually equals `global_input_partition_ids.len()`, but for collapse
    /// tasks that monopolize the executor it is capped at the budget
    /// available when they were bound. Returns `None` if the stage or task
    /// is unknown — e.g. the stage was evicted or the `task_id` (append
    /// slot in `task_infos`) is out of range.
    fn task_vcores(&self, stage_id: usize, task_id: usize) -> Option<u32> {
        self.stages()
            .get(&stage_id)
            .and_then(|s| s.task_infos())
            .and_then(|infos| infos.get(task_id))
            .map(|ti| ti.vcores_consumed)
    }

    /// returns next task to run
    /// (used for testing only)
    #[cfg(test)]
    fn pop_next_task(&mut self, executor_id: &str) -> Result<Option<TaskDescription>>;

    /// Returns the total number of stages in this execution graph.
    fn stage_count(&self) -> usize;

    /// A copy of this graph that can run apart from it.
    ///
    /// This can't return an error. An adaptive graph whose planner can't be
    /// copied returns a copy that still shares that planner's state with this
    /// graph, so running the copy changes this graph's plan. Only a warning in
    /// the log says so.
    fn cloned(&self) -> ExecutionGraphBox;

    /// The graph as a pipelined job's, which places every task at once, or
    /// `None` for a graph that schedules stage by stage.
    fn as_pipelined(&self) -> Option<&PipelinedExecutionGraph> {
        None
    }

    /// Mutable form of [`Self::as_pipelined`].
    fn as_pipelined_mut(&mut self) -> Option<&mut PipelinedExecutionGraph> {
        None
    }
}

/// The lowest id of a running stage of `stages` with a task to hand out.
/// [`ExecutionGraph::pop_next_task`] hands out a task of this stage, so two
/// graphs of one plan hand out the same tasks.
#[cfg(test)]
pub(crate) fn lowest_ready_stage_id(
    stages: &HashMap<usize, ExecutionStage>,
) -> Option<usize> {
    stages
        .iter()
        .filter(|(_, stage)| {
            matches!(stage, ExecutionStage::Running(stage) if stage.available_tasks() > 0)
        })
        .map(|(stage_id, _)| *stage_id)
        .min()
}

/// Reset a still-Running task_info slot so its partitions return to pending.
///
/// The reset only applies when the stage is still on the attempt `task` was
/// bound in and the slot is `Running` on `executor_id`; see
/// [`ExecutionGraph::reset_unlaunched_task`].
pub(crate) fn reset_unlaunched_task_in_stages(
    stages: &mut HashMap<usize, ExecutionStage>,
    task: &TaskDescription,
    executor_id: &str,
) -> bool {
    let key = &task.key;
    let Some(ExecutionStage::Running(stage)) = stages.get_mut(&key.stage_id) else {
        return false;
    };
    if stage.stage_attempt_num != task.stage_attempt_num {
        return false;
    }
    let Some(info) = stage.task_infos.get(key.task_id) else {
        return false;
    };
    match &info.task_status {
        task_status::Status::Running(running) if running.executor_id == executor_id => {}
        _ => return false,
    }
    stage.reset_task_info(key.task_id);
    true
}

/// The stages [`reset_stages_for_lost_executor`] touched, grouped by what the
/// caller still has to do with them.
#[derive(Debug, Default)]
pub(crate) struct LostExecutorResets {
    /// Running stages whose tasks on the lost executor went back to pending.
    pub(crate) reset_running: HashSet<usize>,
    /// Resolved stages that lost input on the executor and need to be rolled
    /// back to unresolved.
    pub(crate) rollback_resolved: HashSet<usize>,
    /// Running stages that lost input on the executor and need to be rolled
    /// back to unresolved.
    pub(crate) rollback_running: HashSet<usize>,
    /// Successful stages whose lost output is still needed. Their tasks on the
    /// executor were reset, so the stage has to run again.
    pub(crate) resubmit_successful: HashSet<usize>,
}

/// The part of [`ExecutionGraph::reset_stages_on_lost_executor`] that the
/// graphs share: forget everything `executor_id` held.
///
/// Tasks of running stages on the executor go back to pending, and input
/// locations on the executor are dropped, marking those inputs incomplete.
/// Successful stages that produced a dropped input have their tasks on the
/// executor reset. Stage transitions (rollback, rerun) are left to the caller.
pub(crate) fn reset_stages_for_lost_executor(
    job_id: &JobId,
    stages: &mut HashMap<usize, ExecutionStage>,
    executor_id: &str,
) -> LostExecutorResets {
    let mut resets = LostExecutorResets::default();
    // collect the input stages that need to resubmit
    let mut resubmit_inputs: HashSet<usize> = HashSet::new();

    // check the unresolved, resolved and running stages
    for (stage_id, stage) in stages.iter_mut() {
        let stage_inputs = match stage {
            ExecutionStage::UnResolved(stage) => &mut stage.inputs,
            ExecutionStage::Resolved(stage) => &mut stage.inputs,
            ExecutionStage::Running(stage) => {
                let reset = stage.reset_tasks(executor_id);
                if reset > 0 {
                    warn!(
                        "Reset {reset} tasks for running job/stage {job_id}/{stage_id} on lost Executor {executor_id}"
                    );
                    resets.reset_running.insert(*stage_id);
                }
                &mut stage.inputs
            }
            _ => continue,
        };

        // For each stage input, check whether there are input locations match that executor
        // and calculate the resubmit input stages if the input stages are successful.
        let mut rollback_stage = false;
        for (input_stage_id, stage_output) in stage_inputs.iter_mut() {
            let mut match_found = false;
            for locs in stage_output.partition_locations.values_mut() {
                let before_len = locs.len();
                locs.retain(|loc| loc.executor_meta.id != executor_id);
                if locs.len() < before_len {
                    match_found = true;
                }
            }
            if match_found {
                stage_output.complete = false;
                rollback_stage = true;
                resubmit_inputs.insert(*input_stage_id);
            }
        }

        if rollback_stage {
            match stage {
                ExecutionStage::Resolved(_) => {
                    resets.rollback_resolved.insert(*stage_id);
                    warn!(
                        "Roll back resolved job/stage {job_id}/{stage_id} and change ShuffleReaderExec back to UnresolvedShuffleExec"
                    );
                }
                ExecutionStage::Running(_) => {
                    resets.rollback_running.insert(*stage_id);
                    warn!(
                        "Roll back running job/stage {job_id}/{stage_id} and change ShuffleReaderExec back to UnresolvedShuffleExec"
                    );
                }
                _ => {}
            }
        }
    }

    // check and reset the successful stages
    for stage_id in &resubmit_inputs {
        if let Some(ExecutionStage::Successful(stage)) = stages.get_mut(stage_id) {
            let reset = stage.reset_tasks(executor_id);
            if reset > 0 {
                resets.resubmit_successful.insert(*stage_id);
                warn!(
                    "Reset {reset} tasks for successful job/stage {job_id}/{stage_id} on lost Executor {executor_id}"
                );
            }
        }
    }

    resets
}

/// [ExecutionGraph] implementation which generates
/// all stages on job submission time
#[derive(Clone)]
pub struct StaticExecutionGraph {
    /// Scheduler currently curating this job, if known.
    scheduler_id: Option<String>,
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
    /// Locations of this `ExecutionGraph` final output locations
    output_locations: Vec<PartitionLocation>,
    /// Failed stage attempts, record the failed stage attempts to limit the retry times.
    /// Map from Stage ID -> Set<Stage_ATTPMPT_NUM>
    failed_stage_attempts: HashMap<usize, HashSet<usize>>,
    /// Session config for this job
    session_config: Arc<SessionConfig>,
    /// Logical plan as a human-readable string, captured at submission time.
    logical_plan: Option<String>,
    /// Physical plan as a human-readable string, captured at submission time.
    physical_plan: Arc<dyn ExecutionPlan>,
}

/// Information about a currently running task.
///
/// Used to track tasks that are in progress and may need to be cancelled
/// when an executor is lost or a job is cancelled.
#[derive(Clone, Debug)]
pub struct RunningTaskInfo {
    /// Append-order slot of this task in `RunningStage.task_infos`;
    /// `(job_id, stage_id, task_id)` is globally unique.
    pub task_id: usize,
    /// The job ID this task belongs to.
    pub job_id: JobId,
    /// The stage ID this task belongs to.
    pub stage_id: usize,
    /// The executor ID where this task is running.
    pub executor_id: String,
}

impl StaticExecutionGraph {
    /// Creates a new `ExecutionGraph` from a physical execution plan.
    ///
    /// This will use the `DistributedPlanner` to break the plan into stages
    /// and build the DAG structure needed for distributed execution.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        scheduler_id: &str,
        job_id: &JobId,
        job_name: &str,
        session_id: &str,
        plan: Arc<dyn ExecutionPlan>,
        queued_at: u64,
        session_config: Arc<SessionConfig>,
        planner: &mut dyn DistributedPlanner,
        logical_plan: Option<String>,
    ) -> Result<Self> {
        let shuffle_stages =
            planner.plan_query_stages(job_id, plan.clone(), session_config.options())?;

        let builder = ExecutionStageBuilder::new(session_config.clone());
        let stages = builder.build(shuffle_stages)?;

        let started_at = timestamp_millis();

        Ok(Self {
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
            output_locations: vec![],
            failed_stage_attempts: HashMap::new(),
            session_config,
            logical_plan,
            physical_plan: plan,
        })
    }

    /// Processing stage status update after task status changing
    fn processing_stages_update(
        &mut self,
        updated_stages: UpdatedStages,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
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
        // Only handle the rollback logic when there are no failed stages
        if updated_stages.failed_stages.is_empty() {
            let mut running_tasks_to_cancel = vec![];
            for (stage_id, failure_reasons) in updated_stages.rollback_running_stages {
                let tasks = self.rollback_running_stage(stage_id, failure_reasons)?;
                running_tasks_to_cancel.extend(tasks);
            }

            for stage_id in updated_stages.resubmit_successful_stages {
                self.rerun_successful_stage(stage_id);
            }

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
            debug!("Job {job_id} is success, finalizing job output ...");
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

    /// Return a Vec of resolvable stage ids
    fn update_stage_output_links(
        &mut self,
        stage_id: usize,
        is_completed: bool,
        locations: Vec<PartitionLocation>,
        output_links: Vec<usize>,
    ) -> Result<Vec<usize>> {
        let mut resolved_stages = vec![];
        let job_id = &self.job_id;
        if output_links.is_empty() {
            // If `output_links` is empty, then this is a final stage
            self.output_locations.extend(locations);
        } else {
            for link in output_links.iter() {
                // If this is an intermediate stage, we need to push its `PartitionLocation`s to the parent stage
                if let Some(linked_stage) = self.stages.get_mut(link) {
                    if let ExecutionStage::UnResolved(linked_unresolved_stage) =
                        linked_stage
                    {
                        linked_unresolved_stage
                            .add_input_partitions(stage_id, locations.clone())?;

                        // If all tasks for this stage are complete, mark the input complete in the parent stage
                        if is_completed {
                            linked_unresolved_stage.complete_input(stage_id);
                        }

                        // If all input partitions are ready, we can resolve any UnresolvedShuffleExec in the parent stage plan
                        if linked_unresolved_stage.resolvable() {
                            resolved_stages.push(linked_unresolved_stage.stage_id);
                        }
                    } else {
                        return Err(BallistaError::Internal(format!(
                            "Error updating job {job_id}: The stage {link} as the output link of stage {stage_id}  should be unresolved"
                        )));
                    }
                } else {
                    return Err(BallistaError::Internal(format!(
                        "Error updating job {job_id}: Invalid output link {stage_id} for stage {link}"
                    )));
                }
            }
        }
        Ok(resolved_stages)
    }

    fn get_running_stage_id(&mut self, black_list: &[usize]) -> Option<usize> {
        let mut running_stage_id = self.stages.iter().find_map(|(stage_id, stage)| {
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
        });

        // If no available tasks found in the running stage,
        // try to find a resolved stage and convert it to the running stage
        if running_stage_id.is_none() {
            if self.revive() {
                running_stage_id = self.get_running_stage_id(black_list);
            } else {
                running_stage_id = None;
            }
        }

        running_stage_id
    }

    fn reset_stages_internal(
        &mut self,
        executor_id: &str,
    ) -> Result<(HashSet<usize>, Vec<RunningTaskInfo>)> {
        let LostExecutorResets {
            reset_running,
            rollback_resolved,
            rollback_running,
            resubmit_successful,
        } = reset_stages_for_lost_executor(&self.job_id, &mut self.stages, executor_id);

        for stage_id in rollback_resolved.iter() {
            self.rollback_resolved_stage(*stage_id)?;
        }

        let mut all_running_tasks = vec![];
        for stage_id in rollback_running.iter() {
            let tasks = self.rollback_running_stage(
                *stage_id,
                HashSet::from([executor_id.to_owned()]),
            )?;
            all_running_tasks.extend(tasks);
        }

        for stage_id in resubmit_successful.iter() {
            self.rerun_successful_stage(*stage_id);
        }

        // Reset tasks of a running final stage re-run, so drop the entries they
        // already added to the job's output. A stage with consumers had its
        // outputs pruned from their inputs above.
        self.output_locations.retain(|loc| {
            loc.executor_meta.id != executor_id
                || !reset_running.contains(&loc.partition_id.stage_id)
        });

        let mut reset_stage = HashSet::new();
        reset_stage.extend(reset_running);
        reset_stage.extend(rollback_resolved);
        reset_stage.extend(rollback_running);
        reset_stage.extend(resubmit_successful);
        Ok((reset_stage, all_running_tasks))
    }

    /// Discard the outputs a rolled-back stage's finished tasks already pushed
    /// to its output links (or, for a final stage, to the job's output). The
    /// stage re-runs every task, so keeping them would produce those
    /// partitions twice.
    fn discard_stage_outputs(&mut self, stage_id: usize, output_links: &[usize]) {
        if output_links.is_empty() {
            self.output_locations
                .retain(|loc| loc.partition_id.stage_id != stage_id);
        }
        for link in output_links {
            if let Some(ExecutionStage::UnResolved(linked_stage)) =
                self.stages.get_mut(link)
                && let Some(stage_output) = linked_stage.inputs.get_mut(&stage_id)
            {
                stage_output.partition_locations.clear();
                stage_output.complete = false;
            }
        }
    }

    /// Clear the stage failure count for this stage if the stage is finally success
    fn clear_stage_failure(&mut self, stage_id: usize) {
        self.failed_stage_attempts.remove(&stage_id);
    }

    /// Mutable stage access for tests that need to build states the
    /// scheduling paths cannot reach on their own (e.g. a plan whose
    /// rewrite fails).
    #[cfg(test)]
    pub(crate) fn stages_mut(&mut self) -> &mut HashMap<usize, ExecutionStage> {
        &mut self.stages
    }
}

impl ExecutionGraph for StaticExecutionGraph {
    fn cloned(&self) -> ExecutionGraphBox {
        Box::new(self.clone())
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
        self.physical_plan.clone()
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
            for running_stage in running_stages {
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
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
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

        let current_running_stages: HashSet<usize> =
            HashSet::from_iter(self.running_stages());

        // Copy the failed stage attempts from self
        let mut failed_stage_attempts: HashMap<usize, HashSet<usize>> = HashMap::new();
        for (stage_id, attempts) in self.failed_stage_attempts.iter() {
            failed_stage_attempts
                .insert(*stage_id, HashSet::from_iter(attempts.iter().copied()));
        }

        let mut resolved_stages = HashSet::new();
        let mut successful_stages = HashSet::new();
        let mut failed_stages = HashMap::new();
        let mut rollback_running_stages = HashMap::new();
        let mut resubmit_successful_stages: HashMap<usize, HashSet<usize>> =
            HashMap::new();
        let mut reset_running_stages: HashMap<usize, HashSet<usize>> = HashMap::new();
        let mut lost_external_inputs: HashSet<usize> = HashSet::new();

        for (stage_id, stage_task_statuses) in job_task_statuses {
            if let Some(stage) = self.stages.get_mut(&stage_id) {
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

                        if let Some(task_status::Status::Failed(failed_task)) = status {
                            let failed_reason = failed_task.failed_reason;

                            match failed_reason {
                                Some(FailedReason::FetchPartitionError(
                                    fetch_partiton_error,
                                )) => {
                                    let failed_attempts = failed_stage_attempts
                                        .entry(stage_id)
                                        .or_default();
                                    failed_attempts.insert(task_stage_attempt_num);
                                    let map_stage_id =
                                        fetch_partiton_error.map_stage_id as usize;
                                    let map_partition_id =
                                        fetch_partiton_error.map_partition_id as usize;
                                    let executor_id = fetch_partiton_error.executor_id;
                                    // A cache's build stage id can match one of this
                                    // job's: the cache inputs the failure names, and
                                    // whether an own input on that executor does too.
                                    // Neither does if an earlier failure in this
                                    // batch removed what was there: the same loss.
                                    let lost_cache = external_fetch_failures(
                                        &running_stage.inputs,
                                        &executor_id,
                                        map_stage_id,
                                        map_partition_id,
                                    );
                                    let lost_own = running_stage
                                        .inputs
                                        .get(&map_stage_id)
                                        .is_some_and(|input| {
                                            input
                                                .partition_locations
                                                .values()
                                                .flatten()
                                                .any(|location| {
                                                    location.executor_meta.id
                                                        == executor_id
                                                })
                                        });
                                    if failed_attempts.len() < max_stage_failures {
                                        if !failed_stages.is_empty() {
                                            let error_msg = format!(
                                                "Stages was marked failed, ignore FetchPartitionError from task {task_identity}"
                                            );
                                            warn!("{error_msg}");
                                        } else {
                                            // Cache data is another job's output: the
                                            // stage waits for it to be rebuilt, and no
                                            // stage of this graph re-runs.
                                            for input in &lost_cache {
                                                running_stage.remove_input_partitions(
                                                    *input,
                                                    map_partition_id,
                                                    &executor_id,
                                                )?;
                                                lost_external_inputs.insert(*input);
                                            }
                                            // There are different removal strategies here.
                                            // We can choose just remove the map_partition_id in the FetchPartitionError, when resubmit the input stage, there are less tasks
                                            // need to rerun, but this might miss many more bad input partitions, lead to more stage level retries in following.
                                            // Here we choose remove all the bad input partitions which match the same executor id in this single input stage.
                                            // There are other more aggressive approaches, like considering the executor is lost and check all the running stages in this graph.
                                            // Or count the fetch failure number on executor and mark the executor lost globally.
                                            if lost_own {
                                                let removed_map_partitions =
                                                    running_stage
                                                        .remove_input_partitions(
                                                            map_stage_id,
                                                            map_partition_id,
                                                            &executor_id,
                                                        )?;
                                                resubmit_successful_stages
                                                    .entry(map_stage_id)
                                                    .or_default()
                                                    .extend(removed_map_partitions);
                                                warn!(
                                                    "Need to resubmit the current running Stage {stage_id} and its map Stage {map_stage_id} due to FetchPartitionError from task {task_identity}"
                                                )
                                            } else if !lost_cache.is_empty() {
                                                warn!(
                                                    "Stage {stage_id} {CACHE_DATA_LOST} on executor {executor_id} (inputs {lost_cache:?}), reported by task {task_identity}; it waits for a rebuild"
                                                )
                                            } else {
                                                warn!(
                                                    "Task {task_identity} failed to fetch from executor {executor_id}, whose data stage {stage_id} already found lost"
                                                )
                                            }
                                            rollback_running_stages
                                                .entry(stage_id)
                                                .or_insert_with(HashSet::new)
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
                                        if !lost_cache.is_empty() {
                                            error_msg.push_str(&format!(
                                                " ({CACHE_DATA_LOST} on executor {executor_id}; retry the query)"
                                            ));
                                        }
                                        error!("{error_msg}");
                                        record_stage_failure(
                                            &mut failed_stages,
                                            stage_id,
                                            error_msg,
                                        );
                                    }
                                }
                                Some(FailedReason::ExecutionError(_)) => {
                                    record_stage_failure(
                                        &mut failed_stages,
                                        stage_id,
                                        failed_task.error,
                                    );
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
                                            // Report the *partitions* that hit the failure
                                            // ceiling — task_id (the append slot) isn't
                                            // user-meaningful under the append-only retries
                                            // model (retries get fresh slots), but
                                            // per-partition failure counters are the
                                            // durable identity.
                                            let over_limit: Vec<usize> = running_stage
                                                .task_infos[task_id]
                                                .global_input_partition_ids
                                                .iter()
                                                .copied()
                                                .filter(|p| {
                                                    running_stage.task_failure_numbers[*p]
                                                        >= max_task_failures
                                                })
                                                .collect();
                                            let subject = if over_limit.len() == 1 {
                                                format!("Task {}", over_limit[0])
                                            } else {
                                                format!("Tasks {over_limit:?}")
                                            };
                                            let error_msg = format!(
                                                "{} in Stage {} failed {} times, fail the stage, most recent failure reason: {:?}",
                                                subject,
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
                        } else if let Some(task_status::Status::Successful(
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

                            let SuccessfulTask {
                                partitions,
                                runtime_stats,
                                window_state,
                                ..
                            } = successful_task;
                            running_stage
                                .append_runtime_stats_reports(task_id, runtime_stats);
                            running_stage
                                .append_window_state_reports(task_id, window_state);

                            locations.append(&mut partition_to_location(
                                &job_id, task_id, stage_id, &endpoint, partitions,
                            ));
                        } else {
                            warn!(
                                "The task {task_identity}'s status is invalid for updating"
                            );
                        }
                    }

                    let is_final_successful = running_stage.is_successful()
                        && !reset_running_stages.contains_key(&stage_id);
                    if is_final_successful {
                        successful_stages.insert(stage_id);
                        // if this stage is final successful, we want to combine the stage metrics to plan's metric set and print out the plan
                        if let Some(stage_metrics) = running_stage.stage_metrics.as_ref()
                        {
                            print_stage_metrics(
                                &job_id,
                                stage_id,
                                running_stage.plan.as_ref(),
                                stage_metrics,
                            );
                        }
                        log_merged_runtime_stats(
                            job_id.as_str(),
                            stage_id,
                            &running_stage.runtime_stats_reports,
                        );
                    }

                    let output_links = running_stage.output_links.clone();
                    resolved_stages.extend(
                        &mut self
                            .update_stage_output_links(
                                stage_id,
                                is_final_successful,
                                locations,
                                output_links,
                            )?
                            .into_iter(),
                    );
                } else if let ExecutionStage::UnResolved(unsolved_stage) = stage {
                    for task_status in stage_task_statuses.into_iter() {
                        let task_stage_attempt_num =
                            task_status.stage_attempt_num as usize;
                        let task_id = task_status.task_id as usize;
                        let task_identity = format!(
                            "TID {}/{}.{}/{}",
                            job_id, stage_id, task_stage_attempt_num, task_id
                        );
                        let mut should_ignore = true;
                        // handle delayed failed tasks if the stage's next attempt is still in UnResolved status.
                        if let Some(task_status::Status::Failed(failed_task)) =
                            task_status.status
                            && unsolved_stage.stage_attempt_num - task_stage_attempt_num
                                == 1
                        {
                            let failed_reason = failed_task.failed_reason;
                            match failed_reason {
                                Some(FailedReason::ExecutionError(_)) => {
                                    should_ignore = false;
                                    failed_stages.insert(stage_id, failed_task.error);
                                }
                                Some(FailedReason::FetchPartitionError(
                                    fetch_partiton_error,
                                )) if failed_stages.is_empty()
                                    && current_running_stages.contains(
                                        &(fetch_partiton_error.map_stage_id as usize),
                                    )
                                    // A cache's build stage id can match one of
                                    // this job's: reset own inputs only, never for
                                    // a failed cache fetch (a lost cache fails the
                                    // stage when it runs again).
                                    && unsolved_stage
                                        .inputs
                                        .contains_key(&(fetch_partiton_error.map_stage_id as usize))
                                    && external_fetch_failures(
                                        &unsolved_stage.inputs,
                                        &fetch_partiton_error.executor_id,
                                        fetch_partiton_error.map_stage_id as usize,
                                        fetch_partiton_error.map_partition_id as usize,
                                    ).is_empty()
                                    && !unsolved_stage
                                        .last_attempt_failure_reasons
                                        .contains(&fetch_partiton_error.executor_id) =>
                                {
                                    should_ignore = false;
                                    unsolved_stage
                                        .last_attempt_failure_reasons
                                        .insert(fetch_partiton_error.executor_id.clone());
                                    let map_stage_id =
                                        fetch_partiton_error.map_stage_id as usize;
                                    let map_partition_id =
                                        fetch_partiton_error.map_partition_id as usize;
                                    let executor_id = fetch_partiton_error.executor_id;
                                    let removed_map_partitions = unsolved_stage
                                        .remove_input_partitions(
                                            map_stage_id,
                                            map_partition_id,
                                            &executor_id,
                                        )?;

                                    let missing_inputs = reset_running_stages
                                        .entry(map_stage_id)
                                        .or_default();
                                    missing_inputs.extend(removed_map_partitions);
                                    warn!(
                                        "Need to reset the current running Stage {map_stage_id} due to late come FetchPartitionError from its parent stage {stage_id} of task {task_identity}"
                                    );

                                    // If the previous other task updates had already mark the map stage success, need to remove it.
                                    if successful_stages.contains(&map_stage_id) {
                                        successful_stages.remove(&map_stage_id);
                                    }
                                    if resolved_stages.contains(&stage_id) {
                                        resolved_stages.remove(&stage_id);
                                    }
                                }
                                _ => {}
                            }
                        }
                        if should_ignore {
                            warn!(
                                "Ignore TaskStatus update of task with TID {task_identity} as the Stage {job_id}/{stage_id} is in UnResolved status"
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

        // The values in `resubmit_successful_stages` and `reset_running_stages`
        // come out of `remove_input_partitions` collecting
        // `loc.map_partition_id`, which under the multi-partition-task model
        // is the source task's `task_id` (see `partition_to_location`).
        // So the set members are task_ids (append slots), not partition ids —
        // bounds check against `task_infos.len()` and pass through to
        // `reset_task_info` / `task_infos[...]` directly.
        //
        // TODO: switch to partition-id semantics — push only the actually-lost
        // partition_ids back into `stage.pending`, avoiding the "redo the
        // whole map task's slice" waste on partial-loss scenarios. Needs
        // `remove_input_partitions` to expose partition_ids (from the outer
        // map key) and a way to partial-reset a still-Running task.
        for (stage_id, missing_task_ids) in &resubmit_successful_stages {
            if let Some(stage) = self.stages.get_mut(stage_id) {
                if let ExecutionStage::Successful(success_stage) = stage {
                    for task_id in missing_task_ids {
                        if *task_id >= success_stage.task_infos.len() {
                            return Err(BallistaError::Internal(format!(
                                "Invalid task_id {} in map stage {} (task_infos has {} entries)",
                                *task_id,
                                stage_id,
                                success_stage.task_infos.len()
                            )));
                        }
                        let task_info = &mut success_stage.task_infos[*task_id];
                        // Update the task info to failed
                        task_info.task_status = task_status::Status::Failed(FailedTask {
                            error: "FetchPartitionError in parent stage".to_owned(),
                            retryable: true,
                            count_to_failures: false,
                            failed_reason: Some(FailedReason::ResultLost(ResultLost {})),
                        });
                    }
                } else {
                    warn!(
                        "Stage {job_id}/{stage_id} is not in Successful state when try to resubmit this stage. "
                    );
                }
            } else {
                return Err(BallistaError::Internal(format!(
                    "Invalid stage ID {stage_id} for job {job_id}"
                )));
            }
        }

        for (stage_id, missing_task_ids) in &reset_running_stages {
            if let Some(stage) = self.stages.get_mut(stage_id) {
                if let ExecutionStage::Running(running_stage) = stage {
                    for task_id in missing_task_ids {
                        if *task_id >= running_stage.task_infos.len() {
                            return Err(BallistaError::Internal(format!(
                                "Invalid task_id {} in map stage {} (task_infos has {} entries)",
                                *task_id,
                                stage_id,
                                running_stage.task_infos.len()
                            )));
                        }
                        running_stage.reset_task_info(*task_id);
                    }
                } else {
                    warn!(
                        "Stage {job_id}/{stage_id} is not in Running state when try to reset the running task. "
                    );
                }
            } else {
                return Err(BallistaError::Internal(format!(
                    "Invalid stage ID {stage_id} for job {job_id}"
                )));
            }
        }

        let job_failing = !failed_stages.is_empty();
        let mut events = self.processing_stages_update(UpdatedStages {
            resolved_stages,
            successful_stages,
            failed_stages,
            rollback_running_stages,
            resubmit_successful_stages: resubmit_successful_stages
                .keys()
                .cloned()
                .collect(),
        })?;
        if !job_failing && !lost_external_inputs.is_empty() {
            let mut inputs: Vec<usize> = lost_external_inputs.into_iter().collect();
            inputs.sort_unstable();
            events.push(QueryStageSchedulerEvent::ExternalInputLost {
                job_id: self.job_id.clone(),
                inputs,
            });
        }
        Ok(events)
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

    /// Reset running and successful stages on a given executor
    /// This will first check the unresolved/resolved/running stages and reset the running tasks and successful tasks.
    /// Then it will check the successful stage and whether there are running parent stages need to read shuffle from it.
    /// If yes, reset the successful tasks and roll back the resolved shuffle recursively.
    ///
    /// Returns the reset stage ids and running tasks should be killed
    fn reset_stages_on_lost_executor(
        &mut self,
        executor_id: &str,
    ) -> Result<(HashSet<usize>, Vec<RunningTaskInfo>)> {
        let mut reset = HashSet::new();
        let mut tasks_to_cancel = vec![];
        loop {
            let reset_stage = self.reset_stages_internal(executor_id)?;
            if !reset_stage.0.is_empty() {
                reset.extend(reset_stage.0.iter());
                tasks_to_cancel.extend(reset_stage.1)
            } else {
                return Ok((reset, tasks_to_cancel));
            }
        }
    }

    fn reset_unlaunched_task(
        &mut self,
        task: &TaskDescription,
        executor_id: &str,
    ) -> bool {
        reset_unlaunched_task_in_stages(&mut self.stages, task, executor_id)
    }

    /// The stages reading a lost external input are rolled back, and wait
    /// unresolved until `resolve_external_input` provides it again.
    fn recovers_external_inputs(&self) -> bool {
        true
    }

    fn resolve_external_input(
        &mut self,
        input_id: usize,
        locations: Vec<Vec<PartitionLocation>>,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
        let mut resolvable = Vec::new();
        for (stage_id, stage) in self.stages.iter_mut() {
            let ExecutionStage::UnResolved(stage) = stage else {
                continue;
            };
            if stage
                .inputs
                .get(&input_id)
                .is_none_or(|input| input.is_complete())
            {
                continue;
            }
            let partitions = external_reader_partitions(stage.plan.as_ref(), input_id)
                .ok_or_else(|| {
                    BallistaError::Internal(format!(
                        "stage {stage_id} waits on external input {input_id} but does not read it"
                    ))
                })?;
            stage.inputs.insert(
                input_id,
                fold_external_locations(locations.clone(), partitions)?,
            );
            if stage.resolvable() {
                resolvable.push(*stage_id);
            }
        }
        for stage_id in &resolvable {
            self.resolve_stage(*stage_id)?;
        }
        Ok(if resolvable.is_empty() {
            vec![]
        } else {
            vec![QueryStageSchedulerEvent::JobUpdated(self.job_id.clone())]
        })
    }

    /// Convert unresolved stage to be resolved
    fn resolve_stage(&mut self, stage_id: usize) -> Result<bool> {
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
    ) -> Result<Vec<RunningTaskInfo>> {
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
            let output_links = stage.output_links.clone();
            let unresolved_stage = stage.to_unresolved(failure_reasons)?;
            self.stages
                .insert(stage_id, ExecutionStage::UnResolved(unresolved_stage));
            self.discard_stage_outputs(stage_id, &output_links);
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
    fn rollback_resolved_stage(&mut self, stage_id: usize) -> Result<bool> {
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

    /// Convert successful stage to be running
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
    fn succeed_job(&mut self) -> Result<()> {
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
            .collect::<Result<Vec<_>>>()?;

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
    fn pop_next_task(&mut self, executor_id: &str) -> Result<Option<TaskDescription>> {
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

        let ready_id = lowest_ready_stage_id(&self.stages);
        let mut next_task = ready_id.and_then(|id| self.stages.get_mut(&id).map(|stage| (id, stage))).map(|(stage_id, stage)| {
            if let ExecutionStage::Running(stage) = stage {
                // pop_next_task hands out a single-partition task — bind path
                // sized to `exec.vcores` lives in `cluster::bind_task_*`.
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

impl Debug for StaticExecutionGraph {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let stages = self
            .stages
            .values()
            .map(|stage| format!("{stage:?}"))
            .collect::<Vec<String>>()
            .join("");
        write!(
            f,
            "ExecutionGraph[job_id={}, session_id={}, available_tasks={}, is_successful={}]\n{}",
            self.job_id,
            self.session_id,
            self.available_tasks(),
            self.is_successful(),
            stages
        )
    }
}

/// Creates a new `TaskInfo` for a task that is about to be scheduled on an
/// executor. The caller sets `global_input_partition_ids` to the partitions this task
/// will process (bind loops draw the slice from `stage.pending`).
pub fn create_task_info(executor_id: String, task_id: usize) -> TaskInfo {
    TaskInfo {
        task_id,
        scheduled_time: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
        launch_time: 0,
        start_exec_time: 0,
        end_exec_time: 0,
        finish_time: 0,
        task_status: task_status::Status::Running(RunningTask { executor_id }),
        global_input_partition_ids: vec![],
        vcores_consumed: 0,
    }
}

/// Utility for building a set of `ExecutionStage`s from
/// a list of `ShuffleWriterExec`.
///
/// This will infer the dependency structure for the stages
/// so that we can construct a DAG from the stages.
pub(crate) struct ExecutionStageBuilder {
    /// Stage ID which is currently being visited
    current_stage_id: usize,
    /// Map from stage ID -> List of child stage IDs
    stage_dependencies: HashMap<usize, Vec<usize>>,
    /// Map from Stage ID -> output link
    output_links: HashMap<usize, Vec<usize>>,
    session_config: Arc<SessionConfig>,
}

impl ExecutionStageBuilder {
    pub fn new(session_config: Arc<SessionConfig>) -> Self {
        Self {
            current_stage_id: 0,
            stage_dependencies: HashMap::new(),
            output_links: HashMap::new(),
            session_config,
        }
    }

    pub fn build(
        mut self,
        stages: Vec<Arc<dyn ShuffleWriter>>,
    ) -> Result<HashMap<usize, ExecutionStage>> {
        let mut execution_stages: HashMap<usize, ExecutionStage> = HashMap::new();
        // First, build the dependency graph
        for stage in &stages {
            accept(stage.as_ref(), &mut self)?;
        }

        // Now, create the execution stages
        for stage in stages {
            let stage_id = stage.stage_id();
            let output_links = self.output_links.remove(&stage_id).unwrap_or_default();

            let child_stages = self
                .stage_dependencies
                .remove(&stage_id)
                .unwrap_or_default();
            // Complete from the start, and kept so rollback can restore them.
            let external_inputs = external_inputs(stage.as_ref());

            let stage = if child_stages.is_empty() {
                ExecutionStage::Resolved(ResolvedStage::new(
                    stage_id,
                    0,
                    stage,
                    output_links,
                    external_inputs,
                    HashSet::new(),
                    self.session_config.clone(),
                ))
            } else {
                let mut stage = UnresolvedStage::new(
                    stage_id,
                    stage,
                    output_links,
                    child_stages,
                    self.session_config.clone(),
                );
                stage.inputs.extend(external_inputs);
                ExecutionStage::UnResolved(stage)
            };
            execution_stages.insert(stage_id, stage);
        }

        Ok(execution_stages)
    }
}

impl ExecutionPlanVisitor for ExecutionStageBuilder {
    type Error = BallistaError;

    fn pre_visit(
        &mut self,
        plan: &dyn ExecutionPlan,
    ) -> std::result::Result<bool, Self::Error> {
        // Handle both ShuffleWriterExec and SortShuffleWriterExec
        if let Some(shuffle_write) = plan.downcast_ref::<ShuffleWriterExec>() {
            self.current_stage_id = shuffle_write.stage_id();
        } else if let Some(shuffle_write) = plan.downcast_ref::<RangeShuffleWriterExec>()
        {
            self.current_stage_id = shuffle_write.stage_id();
        } else if let Some(shuffle_write) = plan.downcast_ref::<SortShuffleWriterExec>() {
            self.current_stage_id = shuffle_write.stage_id();
        } else if let Some(shuffle_write) =
            plan.downcast_ref::<PipelinedShuffleWriterExec>()
        {
            self.current_stage_id = shuffle_write.stage_id();
        } else if let Some(unresolved_shuffle) =
            plan.downcast_ref::<UnresolvedShuffleExec>()
        {
            if let Some(output_links) =
                self.output_links.get_mut(&unresolved_shuffle.stage_id)
            {
                if !output_links.contains(&self.current_stage_id) {
                    output_links.push(self.current_stage_id);
                }
            } else {
                self.output_links
                    .insert(unresolved_shuffle.stage_id, vec![self.current_stage_id]);
            }

            if let Some(deps) = self.stage_dependencies.get_mut(&self.current_stage_id) {
                if !deps.contains(&unresolved_shuffle.stage_id) {
                    deps.push(unresolved_shuffle.stage_id);
                }
            } else {
                self.stage_dependencies
                    .insert(self.current_stage_id, vec![unresolved_shuffle.stage_id]);
            }
        }
        Ok(true)
    }
}

/// Represents the basic unit of work for the Ballista executor.
///
/// One `TaskDescription` drives all of `global_input_partition_ids`'s partitions
/// through one plan-Arc on the assigned executor.
#[derive(Clone)]
pub struct TaskDescription {
    /// The session ID associated with this task's job.
    pub session_id: String,
    /// Task locator: `(job_id, stage_id, task_id)`. `task_id` is this task's
    /// append-order slot in `RunningStage.task_infos`.
    pub key: TaskKey,
    /// The attempt number for this stage (for retry tracking).
    pub stage_attempt_num: usize,
    /// The attempt number for this specific task (for retry tracking).
    pub task_attempt: usize,
    /// The partitions (real plan input indices) this task will process.
    /// Populated at bind time from the stage's `PendingPartitions` cursor
    /// sized to the assigned executor's free vcores. Baked into `plan`
    /// via `task_builder::restrict_plan_to_partitions` before dispatch.
    pub global_input_partition_ids: Vec<usize>,
    /// Vcores this task consumed from the executor's budget at bind time
    /// (`min(global_input_partition_ids.len(), budget.vcores)` for non-collapse
    /// stages, `1` for collapse stages). Forwarded to the executor over the
    /// wire so the memory pool can be sized proportionally.
    pub vcores_consumed: u32,
    /// The physical execution plan to run for this task.
    pub plan: Arc<dyn ExecutionPlan>,
    /// Session configuration for this task's execution context.
    pub session_config: Arc<SessionConfig>,
}

impl Debug for TaskDescription {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let plan = DisplayableExecutionPlan::new(self.plan.as_ref()).indent(false);
        write!(
            f,
            "TaskDescription[session_id: {},job: {}, stage: {}.{}, task_id: {}, task attempt {}]\n{}",
            self.session_id,
            self.key.job_id,
            self.key.stage_id,
            self.stage_attempt_num,
            self.key.task_id,
            self.task_attempt,
            plan
        )
    }
}

impl TaskDescription {
    /// Returns the number of output partitions this task will produce.
    pub fn get_output_partition_number(&self) -> usize {
        // Try ShuffleWriterExec first
        if let Some(shuffle_writer) = self.plan.downcast_ref::<ShuffleWriterExec>() {
            return shuffle_writer
                .shuffle_output_partitioning()
                .map(|partitioning| partitioning.partition_count())
                .unwrap_or(1);
        }
        // Try SortShuffleWriterExec
        if let Some(shuffle_writer) = self.plan.downcast_ref::<SortShuffleWriterExec>() {
            return shuffle_writer
                .shuffle_output_partitioning()
                .partition_count();
        }
        // Default fallback
        1
    }
}

/// The external (cache) inputs that stages not yet running wait for, with
/// repeats. A stage that loses an input is rolled back from running, and a
/// pipelined job's stages are resolved before it is placed, so a lost read can
/// leave an unresolved or a resolved stage waiting.
pub(crate) fn waiting_external_inputs(
    stages: &HashMap<usize, ExecutionStage>,
) -> impl Iterator<Item = usize> + '_ {
    stages
        .values()
        .filter_map(|stage| match stage {
            ExecutionStage::UnResolved(stage) => Some(&stage.inputs),
            ExecutionStage::Resolved(stage) => Some(&stage.inputs),
            _ => None,
        })
        .flatten()
        .filter(|(id, output)| is_external_stage_id(**id) && !output.is_complete())
        .map(|(id, _)| *id)
}

/// Records why `stage_id` failed. A reason saying it lost cache data is kept
/// over a later failure's in the batch: the job's end drops the lost build
/// only if its failure says so.
fn record_stage_failure(
    failed_stages: &mut HashMap<usize, String>,
    stage_id: usize,
    reason: String,
) {
    if !failed_stages
        .get(&stage_id)
        .is_some_and(|kept| kept.contains(CACHE_DATA_LOST))
    {
        failed_stages.insert(stage_id, reason);
    }
}

pub(crate) fn partition_to_location(
    job_id: &JobId,
    map_partition_id: usize,
    stage_id: usize,
    executor: &Arc<ExecutorEndpoint>,
    shuffles: Vec<ShuffleWritePartition>,
) -> Vec<PartitionLocation> {
    shuffles
        .into_iter()
        .map(|shuffle| PartitionLocation {
            map_partition_id,
            partition_id: PartitionId {
                job_id: job_id.to_owned(),
                stage_id,
                partition_id: shuffle.partition_id as usize,
            },
            executor_meta: executor.clone(),
            partition_stats: PartitionStats::new(
                Some(shuffle.num_rows),
                Some(shuffle.num_batches),
                Some(shuffle.num_bytes),
            ),
            file_id: shuffle.file_id,
            is_sort_shuffle: shuffle.is_sort_shuffle,
        })
        .collect()
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;
    use std::sync::Arc;

    use crate::scheduler_server::event::QueryStageSchedulerEvent;
    use ballista_core::error::{BallistaError, Result};
    use ballista_core::serde::protobuf::{
        self, FailedTask, IoError, JobStatus, TaskKilled, failed_task, job_status,
        task_status,
    };

    use crate::cache::{EXTERNAL_STAGE_ID_BASE, is_external_stage_id};
    use crate::state::execution_graph::ExecutionGraph;
    use crate::state::execution_graph::StaticExecutionGraph;
    use crate::state::execution_graph::reset_stages_for_lost_executor;
    use crate::state::execution_stage::ExecutionStage;
    use crate::state::execution_stage::StageOutput;
    use crate::test_utils::{
        aggregation_logical_plan, drain_tasks, execution_failure, fail_plan_rewrites,
        fetch_partition_failure, graph_from_physical, mock_completed_task, mock_executor,
        mock_failed_task, revive_graph_and_complete_next_stage,
        revive_graph_and_complete_next_stage_with_executor, test_adaptive_join_plan,
        test_aggregation_plan, test_coalesce_plan, test_join_plan,
        test_two_aggregations_plan, test_union_all_plan, test_union_plan,
    };
    use ballista_core::JobId;
    use ballista_core::execution_plans::ShuffleReaderExec;
    use ballista_core::extension::SessionConfigExt;
    use ballista_core::serde::scheduler::{
        ExecutorEndpoint, PartitionId, PartitionLocation, PartitionStats,
    };

    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{ExecutionPlan, Partitioning};
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[tokio::test]
    async fn test_intermediate_stage_ids() {
        // A simple aggregation produces a 2-stage graph: one intermediate
        // stage (non-empty output_links) feeding one final stage (empty
        // output_links).
        let graph = test_aggregation_plan(4).await;

        assert_eq!(graph.stages().len(), 2);

        // Exactly one final stage.
        let final_count = graph
            .stages()
            .values()
            .filter(|s| s.output_links().is_empty())
            .count();
        assert_eq!(final_count, 1);

        // Intermediate = all - final = exactly one stage, and none of the
        // returned ids is a final stage.
        let intermediate = graph.intermediate_stage_ids();
        assert_eq!(intermediate.len(), 1);
        for id in &intermediate {
            let stage = graph.stages().get(&(*id as usize)).unwrap();
            assert!(!stage.output_links().is_empty());
        }
    }

    #[tokio::test]
    async fn test_resolve_stage_preserves_stage_on_plan_rewrite_error() -> Result<()> {
        let mut graph = test_aggregation_plan(4).await;
        let stage_id = graph
            .stages
            .iter()
            .find_map(|(stage_id, stage)| {
                matches!(stage, ExecutionStage::UnResolved(_)).then_some(*stage_id)
            })
            .expect("expected an unresolved stage");
        let stage_count = graph.stage_count();
        let original_plan = match graph.stages.get_mut(&stage_id) {
            Some(ExecutionStage::UnResolved(stage)) => {
                for input in stage.inputs.values_mut() {
                    input.complete = true;
                }
                assert!(stage.resolvable());
                fail_plan_rewrites(&mut stage.plan)
            }
            _ => unreachable!(),
        };

        assert!(graph.resolve_stage(stage_id).is_err());
        assert_eq!(graph.stage_count(), stage_count);
        match graph.stages.get(&stage_id) {
            Some(ExecutionStage::UnResolved(stage)) => {
                assert!(Arc::ptr_eq(&stage.plan, &original_plan));
            }
            _ => panic!("expected the original unresolved stage"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_rollback_resolved_stage_preserves_stage_on_plan_rewrite_error()
    -> Result<()> {
        let mut graph = test_aggregation_plan(4).await;
        revive_graph_and_complete_next_stage(&mut graph)?;
        let stage_id = graph
            .stages
            .iter()
            .find_map(|(stage_id, stage)| {
                matches!(stage, ExecutionStage::Resolved(stage) if !stage.inputs.is_empty())
                    .then_some(*stage_id)
            })
            .expect("expected a resolved stage with inputs");
        let stage_count = graph.stage_count();
        let (original_plan, original_attempt) = match graph.stages.get_mut(&stage_id) {
            Some(ExecutionStage::Resolved(stage)) => {
                (fail_plan_rewrites(&mut stage.plan), stage.stage_attempt_num)
            }
            _ => unreachable!(),
        };

        assert!(graph.rollback_resolved_stage(stage_id).is_err());
        assert_eq!(graph.stage_count(), stage_count);
        match graph.stages.get(&stage_id) {
            Some(ExecutionStage::Resolved(stage)) => {
                assert_eq!(stage.stage_attempt_num, original_attempt);
                assert!(Arc::ptr_eq(&stage.plan, &original_plan));
            }
            _ => panic!("expected the original resolved stage"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_rollback_running_stage_preserves_stage_on_plan_rewrite_error()
    -> Result<()> {
        let mut graph = test_aggregation_plan(4).await;
        revive_graph_and_complete_next_stage(&mut graph)?;
        let stage_id = graph
            .stages
            .iter()
            .find_map(|(stage_id, stage)| {
                matches!(stage, ExecutionStage::Resolved(stage) if !stage.inputs.is_empty())
                    .then_some(*stage_id)
            })
            .expect("expected a resolved stage with inputs");
        assert!(graph.revive());
        assert!(graph.pop_next_task("executor-id")?.is_some());
        let stage_count = graph.stage_count();
        let (original_plan, original_attempt, original_pending, original_tasks) =
            match graph.stages.get_mut(&stage_id) {
                Some(ExecutionStage::Running(stage)) => (
                    fail_plan_rewrites(&mut stage.plan),
                    stage.stage_attempt_num,
                    stage.available_tasks(),
                    stage.running_tasks(),
                ),
                _ => unreachable!(),
            };

        assert!(
            graph
                .rollback_running_stage(
                    stage_id,
                    HashSet::from(["executor-id".to_owned()]),
                )
                .is_err()
        );
        assert_eq!(graph.stage_count(), stage_count);
        match graph.stages.get(&stage_id) {
            Some(ExecutionStage::Running(stage)) => {
                assert_eq!(stage.stage_attempt_num, original_attempt);
                assert_eq!(stage.available_tasks(), original_pending);
                assert_eq!(stage.running_tasks(), original_tasks);
                assert!(Arc::ptr_eq(&stage.plan, &original_plan));
            }
            _ => panic!("expected the original running stage"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_fail_job_sets_end_time_and_failed_metadata() -> Result<()> {
        let mut graph = test_aggregation_plan(4).await;
        let start = graph.start_time();
        assert_eq!(graph.end_time(), 0);

        ExecutionGraph::fail_job(&mut graph, "test failure".to_string());

        assert!(
            matches!(
                graph.status().status.as_ref(),
                Some(job_status::Status::Failed(f)) if f.error == "test failure"
            ),
            "expected FailedJob status after fail_job"
        );
        assert!(
            graph.end_time() >= start,
            "end_time ({}) should be set and >= start_time ({})",
            graph.end_time(),
            start
        );

        if let Some(job_status::Status::Failed(failed)) = &graph.status().status {
            assert_eq!(failed.started_at, start);
            assert_eq!(failed.ended_at, graph.end_time());
        } else {
            panic!("missing FailedJob");
        }

        Ok(())
    }

    /// Draining a graph of each plan completes it. A graph of the join, static
    /// or adaptive, hands out its tasks in stage id order, and another graph
    /// of the join hands out the same tasks.
    #[tokio::test]
    async fn test_drain_tasks() -> Result<()> {
        let mut agg_graph = test_aggregation_plan(4).await;

        println!("Graph: {agg_graph:?}");

        drain_tasks(&mut agg_graph)?;

        assert!(
            agg_graph.is_successful(),
            "Failed to complete aggregation plan"
        );

        let mut coalesce_graph = test_coalesce_plan(4).await;

        drain_tasks(&mut coalesce_graph)?;

        assert!(
            coalesce_graph.is_successful(),
            "Failed to complete coalesce plan"
        );

        let mut join_graph = test_join_plan(4).await;

        let join_tasks = drain_tasks(&mut join_graph)?;

        println!("{join_graph:?}");

        assert!(join_graph.is_successful(), "Failed to complete join plan");
        let join_task_stages: Vec<usize> =
            join_tasks.iter().map(|(stage_id, _)| *stage_id).collect();
        assert!(
            join_task_stages.is_sorted(),
            "the stages of the join plan's tasks, in the order they were handed out: \
             {join_task_stages:?}"
        );
        assert_eq!(
            drain_tasks(&mut test_join_plan(4).await)?,
            join_tasks,
            "the tasks another graph of the join plan hands out"
        );

        let mut adaptive_join_graph = test_adaptive_join_plan(4).await;
        let adaptive_join_tasks = drain_tasks(&mut adaptive_join_graph)?;
        assert!(
            adaptive_join_graph.is_successful(),
            "the adaptive graph of the join plan succeeded"
        );
        let adaptive_join_task_stages: Vec<usize> = adaptive_join_tasks
            .iter()
            .map(|(stage_id, _)| *stage_id)
            .collect();
        assert!(
            adaptive_join_task_stages.is_sorted(),
            "the stages of the adaptive join's tasks, in the order they were handed \
             out: {adaptive_join_task_stages:?}"
        );
        assert_eq!(
            drain_tasks(&mut test_adaptive_join_plan(4).await)?,
            adaptive_join_tasks,
            "the tasks another adaptive graph of the join plan hands out"
        );

        let mut union_all_graph = test_union_all_plan(4).await;

        drain_tasks(&mut union_all_graph)?;

        println!("{union_all_graph:?}");

        assert!(
            union_all_graph.is_successful(),
            "Failed to complete union plan"
        );

        let mut union_graph = test_union_plan(4).await;

        drain_tasks(&mut union_graph)?;

        println!("{union_graph:?}");

        assert!(union_graph.is_successful(), "Failed to complete union plan");

        Ok(())
    }

    #[tokio::test]
    async fn test_finalize() -> Result<()> {
        let mut agg_graph = test_aggregation_plan(4).await;

        drain_tasks(&mut agg_graph)?;

        let status = agg_graph.status();

        assert!(matches!(
            status,
            protobuf::JobStatus {
                status: Some(job_status::Status::Successful(_)),
                ..
            }
        ));

        let outputs = agg_graph.output_locations();

        for location in outputs {
            assert_eq!(location.executor_meta.host, "localhost2".to_owned());
        }

        Ok(())
    }

    /// A completed stage leaves one location per task per output partition.
    /// All those from one status update must share the executor's address
    /// rather than each hold a copy of it.
    #[tokio::test]
    async fn locations_from_one_status_update_share_their_executor() -> Result<()> {
        let executor = mock_executor("executor-id1".to_string());
        let mut graph = test_aggregation_plan(4).await;
        graph.revive();

        let mut statuses = vec![];
        while let Some(task) = graph.pop_next_task(&executor.id)? {
            statuses.push(mock_completed_task(task, &executor.id));
        }
        graph.update_task_status(&executor, statuses, 1, 1)?;

        let ExecutionStage::Resolved(reader) = &graph.stages()[&2] else {
            panic!("the stage reading the completed stage should be resolved");
        };
        let locations: Vec<_> = reader.inputs[&1]
            .partition_locations
            .values()
            .flatten()
            .collect();
        // The fixture scans two partitions: two tasks, four outputs each.
        assert_eq!(locations.len(), 8);
        assert_eq!(
            *locations[0].executor_meta,
            ExecutorEndpoint {
                id: "executor-id1".to_string(),
                host: "localhost2".to_string(),
                port: 8080,
            }
        );
        for location in &locations {
            assert!(Arc::ptr_eq(
                &location.executor_meta,
                &locations[0].executor_meta
            ));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_reset_completed_stage_executor_lost() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut join_graph = test_join_plan(4).await;

        // With the improvement of https://github.com/apache/arrow-datafusion/pull/4122,
        // unnecessary RepartitionExec can be removed
        assert_eq!(join_graph.stage_count(), 4);
        assert_eq!(join_graph.available_tasks(), 0);

        // Call revive to move the two leaf Resolved stages to Running
        join_graph.revive();

        assert_eq!(join_graph.stage_count(), 4);
        assert_eq!(join_graph.available_tasks(), 4);

        // Complete the first stage
        revive_graph_and_complete_next_stage_with_executor(&mut join_graph, &executor1)?;

        // Complete the second stage
        revive_graph_and_complete_next_stage_with_executor(&mut join_graph, &executor2)?;

        join_graph.revive();
        // There are 4 tasks pending schedule for the 3rd stage
        assert_eq!(join_graph.available_tasks(), 4);

        // Complete 1 task
        if let Some(task) = join_graph.pop_next_task(&executor1.id)? {
            let task_status = mock_completed_task(task, &executor1.id);
            join_graph.update_task_status(&executor1, vec![task_status], 1, 1)?;
        }
        // Mock 1 running task
        let _task = join_graph.pop_next_task(&executor1.id)?;

        let reset = join_graph.reset_stages_on_lost_executor(&executor1.id)?;

        // Two stages were reset, 1 Running stage rollback to Unresolved and 1 Completed stage move to Running
        assert_eq!(reset.0.len(), 2);
        assert_eq!(join_graph.available_tasks(), 2);

        drain_tasks(&mut join_graph)?;
        assert!(join_graph.is_successful(), "Failed to complete join plan");

        Ok(())
    }

    #[tokio::test]
    async fn test_reset_resolved_stage_executor_lost() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut join_graph = test_join_plan(4).await;

        assert_eq!(join_graph.stage_count(), 4);
        assert_eq!(join_graph.available_tasks(), 0);

        // Call revive to move the two leaf Resolved stages to Running
        join_graph.revive();

        assert_eq!(join_graph.stage_count(), 4);
        assert_eq!(join_graph.available_tasks(), 4);

        // Complete the first stage
        assert_eq!(revive_graph_and_complete_next_stage(&mut join_graph)?, 2);

        // Complete the second stage
        assert_eq!(
            revive_graph_and_complete_next_stage_with_executor(
                &mut join_graph,
                &executor2
            )?,
            2
        );

        // There are 0 tasks pending schedule now
        assert_eq!(join_graph.available_tasks(), 0);

        let reset = join_graph.reset_stages_on_lost_executor(&executor1.id)?;

        // Two stages were reset, 1 Resolved stage rollback to Unresolved and 1 Completed stage move to Running
        assert_eq!(reset.0.len(), 2);
        assert_eq!(join_graph.available_tasks(), 2);

        drain_tasks(&mut join_graph)?;
        assert!(join_graph.is_successful(), "Failed to complete join plan");

        Ok(())
    }

    #[tokio::test]
    async fn test_task_update_after_reset_stage() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;

        assert_eq!(agg_graph.stage_count(), 2);
        assert_eq!(agg_graph.available_tasks(), 0);

        // Call revive to move the leaf Resolved stages to Running
        agg_graph.revive();

        assert_eq!(agg_graph.stage_count(), 2);
        assert_eq!(agg_graph.available_tasks(), 2);

        // Complete the first stage
        revive_graph_and_complete_next_stage_with_executor(&mut agg_graph, &executor1)?;

        // 1st task in the second stage
        if let Some(task) = agg_graph.pop_next_task(&executor2.id)? {
            let task_status = mock_completed_task(task, &executor2.id);
            agg_graph.update_task_status(&executor2, vec![task_status], 1, 1)?;
        }

        // 2rd task in the second stage
        if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
            let task_status = mock_completed_task(task, &executor1.id);
            agg_graph.update_task_status(&executor1, vec![task_status], 1, 1)?;
        }

        // 3rd task in the second stage, scheduled but not completed
        let task = agg_graph.pop_next_task(&executor1.id)?;

        // There is 1 task pending schedule now
        assert_eq!(agg_graph.available_tasks(), 1);

        let reset = agg_graph.reset_stages_on_lost_executor(&executor1.id)?;

        // 3rd task status update comes later.
        let task_status = mock_completed_task(task.unwrap(), &executor1.id);
        agg_graph.update_task_status(&executor1, vec![task_status], 1, 1)?;

        // Two stages were reset, 1 Running stage rollback to Unresolved and 1 Completed stage move to Running
        assert_eq!(reset.0.len(), 2);
        assert_eq!(agg_graph.available_tasks(), 2);

        // Call the reset again
        let reset = agg_graph.reset_stages_on_lost_executor(&executor1.id)?;
        assert_eq!(reset.0.len(), 0);
        assert_eq!(agg_graph.available_tasks(), 2);

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");

        Ok(())
    }

    #[tokio::test]
    async fn test_reset_stages_for_lost_executor() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        agg_graph.revive();

        // Stage 1 completes on executor1
        revive_graph_and_complete_next_stage_with_executor(&mut agg_graph, &executor1)?;

        // One task of stage 2 completes on executor2, another is running on executor1
        let task = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let task_status = mock_completed_task(task, &executor2.id);
        agg_graph.update_task_status(&executor2, vec![task_status], 1, 1)?;
        let _task = agg_graph.pop_next_task(&executor1.id)?.unwrap();

        let job_id = agg_graph.job_id().clone();
        let resets = reset_stages_for_lost_executor(
            &job_id,
            agg_graph.stages_mut(),
            &executor1.id,
        );

        assert_eq!(resets.reset_running, HashSet::from([2]));
        assert_eq!(resets.rollback_running, HashSet::from([2]));
        assert!(resets.rollback_resolved.is_empty());
        assert_eq!(resets.resubmit_successful, HashSet::from([1]));

        // Stage 2 forgot the input it had on executor1 and waits for it again
        let Some(ExecutionStage::Running(stage)) = agg_graph.stages().get(&2) else {
            panic!("stage 2 should still be running");
        };
        let input = &stage.inputs[&1];
        assert!(!input.complete);
        assert!(
            input
                .partition_locations
                .values()
                .flatten()
                .all(|loc| loc.executor_meta.id != executor1.id)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_reset_stages_for_lost_executor_resolved_stage() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut join_graph = test_join_plan(4).await;
        join_graph.revive();

        // One leaf stage completes on executor1, the other on executor2, so the
        // join stage is resolved with an input on each executor.
        revive_graph_and_complete_next_stage_with_executor(&mut join_graph, &executor1)?;
        revive_graph_and_complete_next_stage_with_executor(&mut join_graph, &executor2)?;

        let resolved: Vec<usize> = join_graph
            .stages()
            .iter()
            .filter(|(_, stage)| matches!(stage, ExecutionStage::Resolved(_)))
            .map(|(id, _)| *id)
            .collect();
        let [resolved_id] = resolved[..] else {
            panic!("expected one resolved stage, got {resolved:?}");
        };
        let Some(ExecutionStage::Resolved(stage)) = join_graph.stages().get(&resolved_id)
        else {
            unreachable!();
        };
        let on_executor1 = |output: &StageOutput| {
            output
                .partition_locations
                .values()
                .flatten()
                .any(|loc| loc.executor_meta.id == executor1.id)
        };
        let lost_inputs: HashSet<usize> = stage
            .inputs
            .iter()
            .filter(|(_, output)| on_executor1(output))
            .map(|(id, _)| *id)
            .collect();
        assert!(!lost_inputs.is_empty());

        let job_id = join_graph.job_id().clone();
        let resets = reset_stages_for_lost_executor(
            &job_id,
            join_graph.stages_mut(),
            &executor1.id,
        );

        assert!(resets.reset_running.is_empty());
        assert!(resets.rollback_running.is_empty());
        assert_eq!(resets.rollback_resolved, HashSet::from([resolved_id]));
        assert_eq!(resets.resubmit_successful, lost_inputs);

        // The stage is left resolved for the caller to roll back. The inputs it
        // had on executor1 are incomplete and forget those locations; an input
        // only on executor2 stays complete.
        let Some(ExecutionStage::Resolved(stage)) = join_graph.stages().get(&resolved_id)
        else {
            panic!("stage {resolved_id} should still be resolved");
        };
        for (input_id, output) in &stage.inputs {
            assert!(!on_executor1(output));
            assert_eq!(output.complete, !lost_inputs.contains(input_id));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_reset_stages_for_lost_executor_external_input() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        agg_graph.revive();

        // Stage 1 completes on executor2, and running stage 2 also reads a
        // cache whose data is on executor1.
        revive_graph_and_complete_next_stage_with_executor(&mut agg_graph, &executor2)?;
        agg_graph.revive();
        let Some(ExecutionStage::Running(stage)) = agg_graph.stages_mut().get_mut(&2)
        else {
            panic!("stage 2 should be running");
        };
        let mut output = StageOutput::new();
        output
            .partition_locations
            .insert(0, vec![external_location(7, 0, &executor1.id)]);
        output.complete = true;
        stage.inputs.insert(EXTERNAL_STAGE_ID_BASE, output);

        let job_id = agg_graph.job_id().clone();
        let resets = reset_stages_for_lost_executor(
            &job_id,
            agg_graph.stages_mut(),
            &executor1.id,
        );

        // Stage 2 rolls back to wait for the cache. The cache is another job's
        // output, so no stage of this job is resubmitted for it.
        assert!(resets.reset_running.is_empty());
        assert!(resets.rollback_resolved.is_empty());
        assert_eq!(resets.rollback_running, HashSet::from([2]));
        assert!(resets.resubmit_successful.is_empty());
        assert!(matches!(
            agg_graph.stages().get(&1),
            Some(ExecutionStage::Successful(_))
        ));

        let Some(ExecutionStage::Running(stage)) = agg_graph.stages().get(&2) else {
            panic!("stage 2 should still be running");
        };
        let cache = &stage.inputs[&EXTERNAL_STAGE_ID_BASE];
        assert!(!cache.complete);
        assert!(
            cache
                .partition_locations
                .values()
                .all(|locs| locs.is_empty())
        );
        assert!(stage.inputs[&1].complete);

        Ok(())
    }

    #[tokio::test]
    async fn test_do_not_retry_killed_task() -> Result<()> {
        let executor = mock_executor("executor-id-123".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        // Call revive to move the leaf Resolved stages to Running
        agg_graph.revive();

        // Complete the first stage
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // 1st task in the second stage
        let task1 = agg_graph.pop_next_task(&executor.id)?.unwrap();
        let task_status1 = mock_completed_task(task1, &executor.id);

        // 2rd task in the second stage
        let task2 = agg_graph.pop_next_task(&executor.id)?.unwrap();
        let task_status2 = mock_failed_task(
            task2,
            FailedTask {
                error: "Killed".to_string(),
                retryable: false,
                count_to_failures: false,
                failed_reason: Some(failed_task::FailedReason::TaskKilled(TaskKilled {})),
            },
        );

        agg_graph.update_task_status(
            &executor,
            vec![task_status1, task_status2],
            4,
            4,
        )?;

        assert_eq!(agg_graph.available_tasks(), 2);
        drain_tasks(&mut agg_graph)?;
        assert_eq!(agg_graph.available_tasks(), 0);

        assert!(
            !agg_graph.is_successful(),
            "Expected the agg graph can not complete"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_max_task_failed_count() -> Result<()> {
        let executor = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(2).await;
        // Call revive to move the leaf Resolved stages to Running
        agg_graph.revive();

        // Complete the first stage
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // 1st task in the second stage
        let task1 = agg_graph.pop_next_task(&executor.id)?.unwrap();
        let task_status1 = mock_completed_task(task1, &executor.id);

        // 2rd task in the second stage, failed due to IOError
        let task2 = agg_graph.pop_next_task(&executor.id)?.unwrap();
        let task_status2 = mock_failed_task(
            task2.clone(),
            FailedTask {
                error: "IOError".to_string(),
                retryable: true,
                count_to_failures: true,
                failed_reason: Some(failed_task::FailedReason::IoError(IoError {})),
            },
        );

        agg_graph.update_task_status(
            &executor,
            vec![task_status1, task_status2],
            4,
            4,
        )?;

        assert_eq!(agg_graph.available_tasks(), 1);

        let mut last_attempt = 0;
        // 2rd task's attempts.
        //
        // Under the append-only task_infos model, each retry gets a fresh
        // task_id (rather than reusing the original task's slot). The
        // global_input_partition_ids is what stably identifies "which task is being
        // retried" — assert on that instead of task_id.
        for attempt in 1..5 {
            if let Some(task2_attempt) = agg_graph.pop_next_task(&executor.id)? {
                assert_eq!(
                    task2_attempt.global_input_partition_ids,
                    task2.global_input_partition_ids
                );
                assert_eq!(task2_attempt.task_attempt, attempt);
                last_attempt = task2_attempt.task_attempt;
                let task_status = mock_failed_task(
                    task2_attempt.clone(),
                    FailedTask {
                        error: "IOError".to_string(),
                        retryable: true,
                        count_to_failures: true,
                        failed_reason: Some(failed_task::FailedReason::IoError(
                            IoError {},
                        )),
                    },
                );
                agg_graph.update_task_status(&executor, vec![task_status], 4, 4)?;
            }
        }

        assert!(
            matches!(
                agg_graph.status(),
                JobStatus {
                    status: Some(job_status::Status::Failed(_)),
                    ..
                }
            ),
            "Expected job status to be Failed"
        );

        assert_eq!(last_attempt, 3);

        let failure_reason = format!("{:?}", agg_graph.status);
        assert!(failure_reason.contains(
            "Task 1 in Stage 2 failed 4 times, fail the stage, most recent failure reason"
        ));
        assert!(failure_reason.contains("IOError"));
        assert!(!agg_graph.is_successful());

        Ok(())
    }

    // Aborting a running job (failure or cancellation) must transition every
    // running stage to Failed and return its in-flight tasks for cancellation.
    // `abort_running` is the shared teardown invoked by `abort_job`.
    #[tokio::test]
    async fn test_abort_running_cancels_stages_and_returns_inflight_tasks() -> Result<()>
    {
        let executor = mock_executor("executor-id1".to_string());
        let mut graph = test_join_plan(2).await;

        // Call revive to move the two leaf Resolved stages to Running
        graph.revive();
        assert!(
            graph.running_stages().len() >= 2,
            "expected two concurrently running leaf stages, found {:?}",
            graph.running_stages()
        );

        // Dispatch a task so there is an in-flight task to cancel
        let _task = graph.pop_next_task(&executor.id)?.unwrap();

        // Aborting cancels every running stage and returns its in-flight tasks
        let cancelled = graph.abort_running("job aborted".to_string());

        assert!(
            !cancelled.is_empty(),
            "abort_running must return the in-flight tasks to cancel"
        );
        assert!(
            graph.running_stages().is_empty(),
            "every running stage must be cancelled, found {:?}",
            graph.running_stages()
        );
        assert!(
            matches!(
                graph.status(),
                JobStatus {
                    status: Some(job_status::Status::Failed(_)),
                    ..
                }
            ),
            "the job must be Failed after abort"
        );

        // In-flight tasks of the cancelled stage are recorded as Failed(TaskKilled)
        let has_killed_task = graph.stages.values().any(|stage| match stage {
            ExecutionStage::Failed(failed) => failed.task_infos.iter().any(|info| {
                matches!(
                    &info.task_status,
                    task_status::Status::Failed(FailedTask {
                        failed_reason: Some(failed_task::FailedReason::TaskKilled(_)),
                        ..
                    })
                )
            }),
            _ => false,
        });
        assert!(
            has_killed_task,
            "in-flight tasks must be recorded as Failed(TaskKilled) after abort"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_long_delayed_failed_task_after_executor_lost() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        // Call revive to move the leaf Resolved stages to Running
        agg_graph.revive();

        // Complete the Stage 1
        revive_graph_and_complete_next_stage_with_executor(&mut agg_graph, &executor1)?;

        // 1st task in the Stage 2
        if let Some(task) = agg_graph.pop_next_task(&executor2.id)? {
            let task_status = mock_completed_task(task, &executor2.id);
            agg_graph.update_task_status(&executor2, vec![task_status], 1, 1)?;
        }

        // 2rd task in the Stage 2
        if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
            let task_status = mock_completed_task(task, &executor1.id);
            agg_graph.update_task_status(&executor1, vec![task_status], 1, 1)?;
        }

        // 3rd task in the Stage 2, scheduled on executor 2 but not completed
        let task = agg_graph.pop_next_task(&executor2.id)?;

        // There is 1 task pending schedule now
        assert_eq!(agg_graph.available_tasks(), 1);

        // executor 1 lost
        let reset = agg_graph.reset_stages_on_lost_executor(&executor1.id)?;

        // Two stages were reset, Stage 2 rollback to Unresolved and Stage 1 move to Running
        assert_eq!(reset.0.len(), 2);
        assert_eq!(agg_graph.available_tasks(), 2);

        // Complete the Stage 1 again
        revive_graph_and_complete_next_stage_with_executor(&mut agg_graph, &executor1)?;

        // Stage 2 move to Running
        agg_graph.revive();
        assert_eq!(agg_graph.available_tasks(), 4);

        // 3rd task in Stage 2 update comes very late due to runtime execution error.
        let task_status =
            mock_failed_task(task.unwrap(), execution_failure("ExecutionError"));

        // This long delayed failed task should not failure the stage/job and should not trigger any query stage events
        let query_stage_events =
            agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
        assert!(query_stage_events.is_empty());

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");

        Ok(())
    }

    #[tokio::test]
    async fn test_normal_fetch_failure() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        // Call revive to move the leaf Resolved stages to Running
        agg_graph.revive();

        // Complete the Stage 1
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // 1st task in the Stage 2
        let task1 = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let task_status1 = mock_completed_task(task1, &executor2.id);

        let task2 = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let failed_task = wrapped_fetch_failed_task(&executor1.id, 1, 0);
        assert!(matches!(
            failed_task.failed_reason,
            Some(failed_task::FailedReason::FetchPartitionError(_))
        ));
        let task_status2 = mock_failed_task(task2, failed_task);

        let mut running_task_count = 0;
        while let Some(_task) = agg_graph.pop_next_task(&executor2.id)? {
            running_task_count += 1;
        }
        assert_eq!(running_task_count, 2);

        let stage_events = agg_graph.update_task_status(
            &executor2,
            vec![task_status1, task_status2],
            4,
            4,
        )?;

        assert_eq!(stage_events.len(), 1);
        assert!(matches!(
            stage_events[0],
            QueryStageSchedulerEvent::CancelTasks(_)
        ));

        // Stage 1 is running
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 1);
        assert_eq!(agg_graph.available_tasks(), 2);

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");
        Ok(())
    }

    /// A stage rolled back after one of its tasks succeeded re-runs every task,
    /// so it must drop that task's output: each final partition appears once.
    #[tokio::test]
    async fn test_rollback_discards_partial_final_outputs() -> Result<()> {
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // One final-stage task succeeds, another fails to fetch its input.
        let ok = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let lost = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let statuses = vec![
            mock_completed_task(ok, &executor2.id),
            mock_failed_task(lost, wrapped_fetch_failed_task("executor-id1", 1, 0)),
        ];
        agg_graph.update_task_status(&executor2, statuses, 4, 4)?;

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful());
        assert_eq!(
            location_keys(&agg_graph.output_locations()),
            [(0, 0), (0, 1), (0, 2), (0, 3)]
        );
        Ok(())
    }

    /// The same for a stage feeding another, rolled back on executor loss: the
    /// downstream stage reads each map partition once.
    #[tokio::test]
    async fn test_rollback_discards_partial_stage_outputs() -> Result<()> {
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_two_aggregations_plan(4).await;
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // One Stage 2 task succeeds, then the executor holding its input is lost.
        let ok = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let statuses = vec![mock_completed_task(ok, &executor2.id)];
        agg_graph.update_task_status(&executor2, statuses, 4, 4)?;
        agg_graph.reset_stages_on_lost_executor("executor-id1")?;

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful());
        let Some(ExecutionStage::Successful(stage3)) = agg_graph.stages.get(&3) else {
            panic!("Stage 3 should be successful");
        };
        assert_eq!(
            location_keys(stage3.inputs[&2].partition_locations.values().flatten()),
            (0..4)
                .flat_map(|p| (0..4).map(move |m| (p, m)))
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    /// A running final stage re-runs a lost executor's finished tasks, so their
    /// old entries must leave the job's output.
    #[tokio::test]
    async fn test_executor_loss_discards_reset_final_outputs() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        // Stage 1 runs on executor 1, so losing executor 2 resets final-stage
        // tasks without rolling the stage back.
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // Final-stage task 0 succeeds on executor 1 and task 1 on executor 2,
        // which is then lost.
        for executor in [&executor1, &executor2] {
            let task = agg_graph.pop_next_task(&executor.id)?.unwrap();
            let statuses = vec![mock_completed_task(task, &executor.id)];
            agg_graph.update_task_status(executor, statuses, 4, 4)?;
        }
        agg_graph.reset_stages_on_lost_executor(&executor2.id)?;

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful());
        // Task 0's output stays and task 1's is gone; tasks 2-4 run partitions 1-3.
        assert_eq!(
            location_keys(&agg_graph.output_locations()),
            [(0, 0), (0, 2), (0, 3), (0, 4)]
        );

        // A finished job's output stays: nothing would re-run it.
        agg_graph.reset_stages_on_lost_executor(&executor1.id)?;
        assert_eq!(agg_graph.output_locations().len(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn test_many_fetch_failures_in_one_stage() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let executor3 = mock_executor("executor-id3".to_string());
        let mut agg_graph = test_two_aggregations_plan(8).await;

        agg_graph.revive();
        assert_eq!(agg_graph.stage_count(), 3);

        // Complete the Stage 1
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // Complete the Stage 2, 5 tasks run on executor_2 and 3 tasks run on executor_1
        for _i in 0..5 {
            if let Some(task) = agg_graph.pop_next_task(&executor2.id)? {
                let task_status = mock_completed_task(task, &executor2.id);
                agg_graph.update_task_status(&executor2, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 3);
        for _i in 0..3 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                let task_status = mock_completed_task(task, &executor1.id);
                agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
            }
        }

        // Run Stage 3, 6 tasks failed due to FetchPartitionError on different map partitions on executor_2
        let mut many_fetch_failure_status = vec![];
        for part in 2..8 {
            if let Some(task) = agg_graph.pop_next_task(&executor3.id)? {
                let task_status = mock_failed_task(
                    task,
                    fetch_partition_failure(&executor2.id, 2, part),
                );
                many_fetch_failure_status.push(task_status);
            }
        }
        assert_eq!(many_fetch_failure_status.len(), 6);
        agg_graph.update_task_status(&executor3, many_fetch_failure_status, 4, 4)?;

        // The Running stage should be Stage 2 now
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 5);

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");
        Ok(())
    }

    #[tokio::test]
    async fn test_many_consecutive_stage_fetch_failures() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        // Call revive to move the leaf Resolved stages to Running
        agg_graph.revive();

        for attempt in 0..6 {
            revive_graph_and_complete_next_stage(&mut agg_graph)?;

            // 1rd task in the Stage 2, failed due to FetchPartitionError
            if let Some(task1) = agg_graph.pop_next_task(&executor2.id)? {
                let task_status1 = mock_failed_task(
                    task1.clone(),
                    fetch_partition_failure(&executor1.id, 1, 0),
                );

                let stage_events =
                    agg_graph.update_task_status(&executor2, vec![task_status1], 4, 4)?;

                if attempt < 3 {
                    // No JobRunningFailed stage events
                    assert_eq!(stage_events.len(), 0);
                    // Stage 1 is running
                    let running_stage = agg_graph.running_stages();
                    assert_eq!(running_stage.len(), 1);
                    assert_eq!(running_stage[0], 1);
                    assert_eq!(agg_graph.available_tasks(), 2);
                } else {
                    // Job is failed after exceeds the max_stage_failures
                    assert_eq!(stage_events.len(), 1);
                    assert!(matches!(
                        stage_events[0],
                        QueryStageSchedulerEvent::JobRunningFailed { .. }
                    ));
                    // Stage 2 is still running
                    let running_stage = agg_graph.running_stages();
                    assert_eq!(running_stage.len(), 1);
                    assert_eq!(running_stage[0], 2);
                }
            }
        }

        drain_tasks(&mut agg_graph)?;
        assert!(!agg_graph.is_successful(), "Expect to fail the agg plan");

        let failure_reason = format!("{:?}", agg_graph.status());
        assert!(failure_reason.contains("Job failed due to stage 2 failed: Stage 2 has failed 4 times, most recent failure reason"));
        assert!(failure_reason.contains("FetchPartitionError"));

        Ok(())
    }

    #[tokio::test]
    async fn test_long_delayed_fetch_failures() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let executor3 = mock_executor("executor-id3".to_string());
        let mut agg_graph = test_two_aggregations_plan(8).await;

        agg_graph.revive();
        assert_eq!(agg_graph.stage_count(), 3);

        // Complete the Stage 1
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // Complete the Stage 2, 5 tasks run on executor_2, 2 tasks run on executor_1, 1 task runs on executor_3
        for _i in 0..5 {
            if let Some(task) = agg_graph.pop_next_task(&executor2.id)? {
                let task_status = mock_completed_task(task, &executor2.id);
                agg_graph.update_task_status(&executor2, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 3);

        for _i in 0..2 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                let task_status = mock_completed_task(task, &executor1.id);
                agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
            }
        }

        if let Some(task) = agg_graph.pop_next_task(&executor3.id)? {
            let task_status = mock_completed_task(task, &executor3.id);
            agg_graph.update_task_status(&executor3, vec![task_status], 4, 4)?;
        }
        assert_eq!(agg_graph.available_tasks(), 0);

        //Run Stage 3
        // 1st task scheduled
        let task_1 = agg_graph.pop_next_task(&executor3.id)?.unwrap();
        // 2nd task scheduled
        let task_2 = agg_graph.pop_next_task(&executor3.id)?.unwrap();
        // 3rd task scheduled
        let task_3 = agg_graph.pop_next_task(&executor3.id)?.unwrap();
        // 4th task scheduled
        let task_4 = agg_graph.pop_next_task(&executor3.id)?.unwrap();
        // 5th task scheduled
        let task_5 = agg_graph.pop_next_task(&executor3.id)?.unwrap();

        // Stage 3, 1st task failed due to FetchPartitionError(executor2)
        let task_status_1 =
            mock_failed_task(task_1, fetch_partition_failure(&executor2.id, 2, 0));
        agg_graph.update_task_status(&executor3, vec![task_status_1], 4, 4)?;

        // The Running stage is Stage 2 now
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 5);

        // Stage 3, 2nd task failed due to FetchPartitionError(executor2)
        let task_status_2 =
            mock_failed_task(task_2, fetch_partition_failure(&executor2.id, 2, 1));
        // This task update should be ignored
        agg_graph.update_task_status(&executor3, vec![task_status_2], 4, 4)?;
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 5);

        // Stage 3, 3rd task failed due to FetchPartitionError(executor1)
        let task_status_3 =
            mock_failed_task(task_3, fetch_partition_failure(&executor1.id, 2, 1));
        // This task update should be handled because it has a different failure reason
        agg_graph.update_task_status(&executor3, vec![task_status_3], 4, 4)?;
        // Running stage is still Stage 2, but available tasks changed to 7
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 7);

        // Finish 4 tasks in Stage 2, to make some progress
        for _i in 0..4 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                let task_status = mock_completed_task(task, &executor1.id);
                agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 3);

        // Stage 3, 4th task failed due to FetchPartitionError(executor1)
        let task_status_4 =
            mock_failed_task(task_4, fetch_partition_failure(&executor1.id, 2, 1));
        // This task update should be ignored because the same failure reason is already handled
        agg_graph.update_task_status(&executor3, vec![task_status_4], 4, 4)?;
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 3);

        // Finish the other 3 tasks in Stage 2
        for _i in 0..3 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                let task_status = mock_completed_task(task, &executor1.id);
                agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 0);

        // Stage 3, the very long delayed 5th task failed due to FetchPartitionError(executor3)
        // Although the failure reason is new, but this task should be ignored
        // Because its map stage's new attempt is finished and this stage's new attempt is running
        let task_status_5 =
            mock_failed_task(task_5, fetch_partition_failure(&executor3.id, 2, 1));
        agg_graph.update_task_status(&executor3, vec![task_status_5], 4, 4)?;
        // Stage 3's new attempt is running
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 3);
        assert_eq!(agg_graph.available_tasks(), 8);

        // There is one failed stage attempts: Stage 3. Stage 2 does not count to failed attempts
        assert_eq!(agg_graph.failed_stage_attempts.len(), 1);
        assert_eq!(
            agg_graph.failed_stage_attempts.get(&3).cloned(),
            Some(HashSet::from([0]))
        );
        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");
        // Failed stage attempts are cleaned
        assert_eq!(agg_graph.failed_stage_attempts.len(), 0);

        Ok(())
    }

    #[tokio::test]
    // This test case covers a race condition in delayed fetch failure handling:
    // TaskStatus of input stage's new attempt come together with the parent stage's delayed FetchFailure
    async fn test_long_delayed_fetch_failures_race_condition() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let executor3 = mock_executor("executor-id3".to_string());
        let mut agg_graph = test_two_aggregations_plan(8).await;

        agg_graph.revive();
        assert_eq!(agg_graph.stage_count(), 3);

        // Complete the Stage 1
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // Complete the Stage 2, 5 tasks run on executor_2, 3 tasks run on executor_1
        for _i in 0..5 {
            if let Some(task) = agg_graph.pop_next_task(&executor2.id)? {
                let task_status = mock_completed_task(task, &executor2.id);
                agg_graph.update_task_status(&executor2, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 3);

        for _i in 0..3 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                let task_status = mock_completed_task(task, &executor1.id);
                agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 0);

        // Run Stage 3
        // 1st task scheduled
        let task_1 = agg_graph.pop_next_task(&executor3.id)?.unwrap();
        // 2nd task scheduled
        let task_2 = agg_graph.pop_next_task(&executor3.id)?.unwrap();

        // Stage 3, 1st task failed due to FetchPartitionError(executor2)
        let task_status_1 =
            mock_failed_task(task_1, fetch_partition_failure(&executor2.id, 2, 0));
        agg_graph.update_task_status(&executor3, vec![task_status_1], 4, 4)?;

        // The Running stage is Stage 2 now
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 5);

        // Complete the 5 tasks in Stage 2's new attempts
        let mut task_status_vec = vec![];
        for _i in 0..5 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                task_status_vec.push(mock_completed_task(task, &executor1.id))
            }
        }

        // Stage 3, 2nd task failed due to FetchPartitionError(executor1)
        let task_status_2 =
            mock_failed_task(task_2, fetch_partition_failure(&executor1.id, 2, 1));
        task_status_vec.push(task_status_2);

        // TaskStatus of Stage 2 come together with Stage 3 delayed FetchFailure update.
        // The successful tasks from Stage 2 would try to succeed the Stage2 and the delayed fetch failure try to reset the TaskInfo
        agg_graph.update_task_status(&executor3, task_status_vec, 4, 4)?;
        //The Running stage is still Stage 2, 3 new pending tasks added due to FetchPartitionError(executor1)
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 3);

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");

        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_failures_in_different_stages() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let executor3 = mock_executor("executor-id3".to_string());
        let mut agg_graph = test_two_aggregations_plan(8).await;

        agg_graph.revive();
        assert_eq!(agg_graph.stage_count(), 3);

        // Complete the Stage 1
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // Complete the Stage 2, 5 tasks run on executor_2, 3 tasks run on executor_1
        for _i in 0..5 {
            if let Some(task) = agg_graph.pop_next_task(&executor2.id)? {
                let task_status = mock_completed_task(task, &executor2.id);
                agg_graph.update_task_status(&executor2, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 3);
        for _i in 0..3 {
            if let Some(task) = agg_graph.pop_next_task(&executor1.id)? {
                let task_status = mock_completed_task(task, &executor1.id);
                agg_graph.update_task_status(&executor1, vec![task_status], 4, 4)?;
            }
        }
        assert_eq!(agg_graph.available_tasks(), 0);

        // Run Stage 3
        // 1rd task in the Stage 3, failed due to FetchPartitionError(executor1)
        if let Some(task1) = agg_graph.pop_next_task(&executor3.id)? {
            let task_status1 =
                mock_failed_task(task1, fetch_partition_failure(&executor1.id, 2, 0));

            let _stage_events =
                agg_graph.update_task_status(&executor3, vec![task_status1], 4, 4)?;
        }
        // The Running stage is Stage 2 now
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 2);
        assert_eq!(agg_graph.available_tasks(), 3);

        // 1rd task in the Stage 2's new attempt, failed due to FetchPartitionError(executor1)
        if let Some(task1) = agg_graph.pop_next_task(&executor3.id)? {
            let task_status1 =
                mock_failed_task(task1, fetch_partition_failure(&executor1.id, 1, 0));
            let _stage_events =
                agg_graph.update_task_status(&executor3, vec![task_status1], 4, 4)?;
        }
        // The Running stage is Stage 1 now
        let running_stage = agg_graph.running_stages();
        assert_eq!(running_stage.len(), 1);
        assert_eq!(running_stage[0], 1);
        assert_eq!(agg_graph.available_tasks(), 2);

        // There are two failed stage attempts: Stage 2 and Stage 3
        assert_eq!(agg_graph.failed_stage_attempts.len(), 2);
        assert_eq!(
            agg_graph.failed_stage_attempts.get(&2).cloned(),
            Some(HashSet::from([1]))
        );
        assert_eq!(
            agg_graph.failed_stage_attempts.get(&3).cloned(),
            Some(HashSet::from([0]))
        );

        drain_tasks(&mut agg_graph)?;
        assert!(agg_graph.is_successful(), "Failed to complete agg plan");
        assert_eq!(agg_graph.failed_stage_attempts.len(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_failure_with_normal_task_failure() -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let executor2 = mock_executor("executor-id2".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;

        // Complete the Stage 1
        revive_graph_and_complete_next_stage(&mut agg_graph)?;

        // 1st task in the Stage 2
        let task1 = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let task_status1 = mock_completed_task(task1, &executor2.id);

        // 2nd task in the Stage 2, failed due to FetchPartitionError
        let task2 = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let task_status2 =
            mock_failed_task(task2, fetch_partition_failure(&executor1.id, 1, 0));

        // 3rd task in the Stage 2, failed due to ExecutionError
        let task3 = agg_graph.pop_next_task(&executor2.id)?.unwrap();
        let task_status3 = mock_failed_task(task3, execution_failure("ExecutionError"));

        let stage_events = agg_graph.update_task_status(
            &executor2,
            vec![task_status1, task_status2, task_status3],
            4,
            4,
        )?;

        assert_eq!(stage_events.len(), 1);
        assert!(matches!(
            stage_events[0],
            QueryStageSchedulerEvent::JobRunningFailed { .. }
        ));

        drain_tasks(&mut agg_graph)?;
        assert!(!agg_graph.is_successful(), "Expect to fail the agg plan");

        let failure_reason = format!("{:?}", agg_graph.status);
        assert!(failure_reason.contains("Job failed due to stage 2 failed"));
        assert!(failure_reason.contains("ExecutionError"));

        Ok(())
    }

    fn wrapped_fetch_failed_task(
        executor_id: &str,
        map_stage_id: usize,
        map_partition_id: usize,
    ) -> FailedTask {
        let err = BallistaError::DataFusionError(Box::new(
            BallistaError::FetchFailed(
                executor_id.to_owned(),
                map_stage_id,
                map_partition_id,
                "FetchPartitionError".to_owned(),
            )
            .into_datafusion(),
        ));
        FailedTask::from(err)
    }

    /// `(output partition, map partition)` of each location, sorted.
    fn location_keys<'a>(
        locations: impl IntoIterator<Item = &'a PartitionLocation>,
    ) -> Vec<(usize, usize)> {
        let mut keys = locations
            .into_iter()
            .map(|l| (l.partition_id.partition_id, l.map_partition_id))
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    /// A cache's location: partition `partition` of the build job's stage
    /// `stage`, on `executor`.
    fn external_location(
        stage: usize,
        partition: usize,
        executor: &str,
    ) -> PartitionLocation {
        PartitionLocation {
            map_partition_id: partition,
            partition_id: PartitionId::new(&JobId::new("cache-job"), stage, partition),
            executor_meta: Arc::new(ExecutorEndpoint {
                id: executor.to_owned(),
                host: "localhost".to_owned(),
                port: 0,
            }),
            partition_stats: PartitionStats::default(),
            file_id: Some(0),
            is_sort_shuffle: false,
        }
    }

    fn cache_reader_of(plan: &Arc<dyn ExecutionPlan>) -> Option<&ShuffleReaderExec> {
        plan.downcast_ref::<ShuffleReaderExec>()
            .filter(|reader| is_external_stage_id(reader.stage_id))
            .or_else(|| plan.children().into_iter().find_map(cache_reader_of))
    }

    /// A job unioning an aggregation (its own stages) with a one-partition read
    /// of a cache at `location`, with the stage reading both and its own input.
    async fn graph_reading_a_cache(
        location: PartitionLocation,
    ) -> Result<(StaticExecutionGraph, usize, usize)> {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(2),
        );
        let logical = aggregation_logical_plan(2);
        let aggregate = ctx
            .state()
            .create_physical_plan(&ctx.state().optimize(&logical)?)
            .await?;
        let reader = ShuffleReaderExec::try_new(
            EXTERNAL_STAGE_ID_BASE,
            vec![vec![location]],
            aggregate.schema(),
            Partitioning::UnknownPartitioning(1),
        )?;
        let plan = UnionExec::try_new(vec![aggregate, Arc::new(reader)])?;
        let graph = graph_from_physical(plan, SessionConfig::new_with_ballista());
        let (reading, own_input) = graph
            .stages
            .iter()
            .find_map(|(id, stage)| match stage {
                ExecutionStage::UnResolved(s) if cache_reader_of(&s.plan).is_some() => {
                    let own = s.inputs.keys().find(|i| !is_external_stage_id(**i));
                    Some((*id, *own?))
                }
                _ => None,
            })
            .expect("a stage reads the cache and its own input");
        Ok((graph, reading, own_input))
    }

    /// A stage reads both its job's own shuffle output and a cache. Losing the
    /// executor holding only the job's own output is ordinary recovery: the
    /// stage rolls back, turning its cache reader back into a placeholder too,
    /// and re-resolves with the reader restored from its registered input. A
    /// late fetch failure for the cache, whose build stage id is the same as the
    /// job's own input's, resets nothing. The job succeeds.
    #[tokio::test]
    async fn losing_own_shuffle_output_restores_the_cache_reader() -> Result<()> {
        /// The own input's stage id, which the cache's build stage shares.
        const OWN_INPUT: usize = 2;
        let (mut graph, reading, own_input) =
            graph_reading_a_cache(external_location(OWN_INPUT, 0, "executor-cache"))
                .await?;
        assert_eq!(own_input, OWN_INPUT);

        // The job's own stages complete on executor 1, then a task of the stage
        // reading both their output and the cache starts on executor 2.
        revive_graph_and_complete_next_stage(&mut graph)?;
        revive_graph_and_complete_next_stage(&mut graph)?;
        graph.revive();
        let executor2 = mock_executor("executor-id2".to_string());
        let late_task = graph.pop_next_task(&executor2.id)?.unwrap();

        // Executor 1 holds only the job's own output: ordinary recovery.
        assert!(!graph.reads_external_data_on("executor-id1"));
        graph.reset_stages_on_lost_executor("executor-id1")?;
        let ExecutionStage::UnResolved(stage) = &graph.stages[&reading] else {
            panic!("the stage reading the cache rolls back");
        };
        assert!(
            cache_reader_of(&stage.plan).is_none(),
            "its reader is a placeholder"
        );

        // The own input re-runs, one task on the cache's executor. The late
        // task then fails fetching the cache, under the own input's stage id:
        // the own task's output there is kept, not re-run.
        revive_graph_and_complete_next_stage(&mut graph)?;
        graph.revive();
        let cache_executor = mock_executor("executor-cache".to_string());
        let own_task = graph.pop_next_task(&cache_executor.id)?.unwrap();
        let done = mock_completed_task(own_task, &cache_executor.id);
        graph.update_task_status(&cache_executor, vec![done], 1, 1)?;
        let pending = |graph: &StaticExecutionGraph| match &graph.stages[&own_input] {
            ExecutionStage::Running(stage) => stage.available_tasks(),
            _ => panic!("the own input is running"),
        };
        let before = pending(&graph);
        let failed = mock_failed_task(
            late_task,
            wrapped_fetch_failed_task(&cache_executor.id, own_input, 0),
        );
        graph.update_task_status(&executor2, vec![failed], 1, 1)?;
        assert_eq!(pending(&graph), before, "no own task re-runs");

        drain_tasks(&mut graph)?;
        assert!(graph.is_successful());
        let ExecutionStage::Successful(stage) = &graph.stages[&reading] else {
            panic!("the stage reading the cache succeeds");
        };
        let reader = cache_reader_of(&stage.plan).expect("the cache reader is restored");
        assert!(
            reader
                .partition
                .iter()
                .flatten()
                .all(|location| location.executor_meta.id == "executor-cache")
        );
        Ok(())
    }

    /// A stage reads its own stage 1, run on executor 1, and a cache built in
    /// another job's stage `cache_stage`. A failed fetch naming a cache location
    /// rolls the stage back to wait for a rebuild, even under a stage id of the
    /// job's own, without re-running stage 1. One naming only the job's own
    /// output re-runs stage 1 as usual, and one naming both does both.
    #[rstest::rstest]
    #[case::own_output_lost_on_the_cache_executor("executor-id1", 7, 3, false, true)]
    #[case::both_lost_on_one_executor("executor-id1", 1, 0, true, true)]
    #[tokio::test]
    async fn a_failed_fetch_recovers_what_it_names(
        #[case] cache_executor: &str,
        #[case] cache_stage: usize,
        #[case] cache_partition: usize,
        #[case] cache_lost: bool,
        #[case] own_lost: bool,
    ) -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let mut agg_graph = test_aggregation_plan(4).await;
        revive_graph_and_complete_next_stage(&mut agg_graph)?;
        agg_graph.revive();
        let Some(ExecutionStage::Running(stage)) = agg_graph.stages.get_mut(&2) else {
            panic!("stage 2 should be running");
        };
        let location = external_location(cache_stage, cache_partition, cache_executor);
        let mut output = StageOutput::new();
        output.partition_locations.insert(0, vec![location]);
        output.complete = true;
        stage.inputs.insert(EXTERNAL_STAGE_ID_BASE, output);

        // A stage 2 task fails to fetch partition 0 of stage 1 from the cache's
        // executor.
        let task = agg_graph.pop_next_task(&executor1.id)?.unwrap();
        let failed =
            mock_failed_task(task, wrapped_fetch_failed_task(cache_executor, 1, 0));
        let events = agg_graph.update_task_status(&executor1, vec![failed], 4, 4)?;

        assert!(
            !events.iter().any(|event| matches!(
                event,
                QueryStageSchedulerEvent::JobRunningFailed { .. }
            )),
            "{events:?}"
        );
        let reported = events.iter().any(|event| {
            matches!(event, QueryStageSchedulerEvent::ExternalInputLost { inputs, .. }
                if inputs == &vec![EXTERNAL_STAGE_ID_BASE])
        });
        assert_eq!(reported, cache_lost, "{events:?}");
        assert!(matches!(
            agg_graph.stages.get(&2),
            Some(ExecutionStage::UnResolved(_))
        ));
        let stage1_rerun = !matches!(
            agg_graph.stages.get(&1),
            Some(ExecutionStage::Successful(_))
        );
        assert_eq!(
            stage1_rerun, own_lost,
            "stage 1 re-runs only for its own loss"
        );
        Ok(())
    }

    /// Two stage 2 tasks fail fetching a cache from one executor in one batch.
    /// The first removes every location there, so the second matches nothing;
    /// it is the same loss: reported once, and stage 1 does not re-run, even
    /// when the cache's build stage id is its.
    #[rstest::rstest]
    #[case::build_stage_not_an_input(3)]
    #[case::build_stage_is_an_own_input(1)]
    #[tokio::test]
    async fn a_repeat_fetch_failure_for_lost_cache_data_only_rolls_back(
        #[case] cache_stage: usize,
    ) -> Result<()> {
        let executor1 = mock_executor("executor-id1".to_string());
        let mut graph = test_aggregation_plan(4).await;
        revive_graph_and_complete_next_stage(&mut graph)?;
        graph.revive();
        let Some(ExecutionStage::Running(stage)) = graph.stages.get_mut(&2) else {
            panic!("stage 2 should be running");
        };
        let mut output = StageOutput::new();
        for partition in 0..2 {
            let location = external_location(cache_stage, partition, "executor-cache");
            output.partition_locations.insert(partition, vec![location]);
        }
        output.complete = true;
        stage.inputs.insert(EXTERNAL_STAGE_ID_BASE, output);

        let mut failed = vec![];
        for partition in 0..2 {
            let task = graph.pop_next_task(&executor1.id)?.unwrap();
            let fetch =
                wrapped_fetch_failed_task("executor-cache", cache_stage, partition);
            failed.push(mock_failed_task(task, fetch));
        }
        let events = graph.update_task_status(&executor1, failed, 4, 4)?;

        let reports = events
            .iter()
            .filter(|event| {
                matches!(event, QueryStageSchedulerEvent::ExternalInputLost { inputs, .. }
                    if inputs == &vec![EXTERNAL_STAGE_ID_BASE])
            })
            .count();
        assert_eq!(reports, 1, "{events:?}");
        assert!(matches!(
            graph.stages.get(&2),
            Some(ExecutionStage::UnResolved(_))
        ));
        assert!(
            matches!(graph.stages.get(&1), Some(ExecutionStage::Successful(_))),
            "stage 1 does not re-run"
        );
        Ok(())
    }

    /// The stage reading a cache loses its data after one of its tasks
    /// finished: it rolls back and waits, no other stage re-runs, and once the
    /// rebuild's locations are provided, in another partition count, it reads
    /// them and the job succeeds, with each output partition once.
    #[tokio::test]
    async fn a_lost_cache_is_read_again_once_rebuilt() -> Result<()> {
        let (mut graph, reading, _) =
            graph_reading_a_cache(external_location(1, 0, "executor-cache")).await?;
        revive_graph_and_complete_next_stage(&mut graph)?;
        revive_graph_and_complete_next_stage(&mut graph)?;
        graph.revive();
        let executor2 = mock_executor("executor-id2".to_string());
        let done = graph.pop_next_task(&executor2.id)?.unwrap();
        let task = graph.pop_next_task(&executor2.id)?.unwrap();
        let statuses = vec![
            mock_completed_task(done, &executor2.id),
            mock_failed_task(task, wrapped_fetch_failed_task("executor-cache", 1, 0)),
        ];
        let events = graph.update_task_status(&executor2, statuses, 4, 4)?;
        assert!(events.iter().any(|event| matches!(
            event,
            QueryStageSchedulerEvent::ExternalInputLost { inputs, .. }
                if inputs == &vec![EXTERNAL_STAGE_ID_BASE]
        )));
        assert!(matches!(
            graph.stages[&reading],
            ExecutionStage::UnResolved(_)
        ));
        assert_eq!(
            graph.waiting_external_inputs(),
            vec![EXTERNAL_STAGE_ID_BASE]
        );
        assert!(
            graph
                .stages
                .iter()
                .filter(|(id, _)| **id != reading)
                .all(|(_, stage)| matches!(stage, ExecutionStage::Successful(_))),
            "no stage of the job re-runs"
        );

        // Rebuilt in two partitions; the reader declares one.
        let rebuilt = vec![
            vec![external_location(4, 0, "executor-new")],
            vec![external_location(4, 1, "executor-new")],
        ];
        let events = graph.resolve_external_input(EXTERNAL_STAGE_ID_BASE, rebuilt)?;
        assert!(matches!(
            events.as_slice(),
            [QueryStageSchedulerEvent::JobUpdated(_)]
        ));
        drain_tasks(&mut graph)?;
        assert!(graph.is_successful());
        let ExecutionStage::Successful(stage) = &graph.stages[&reading] else {
            panic!("the stage reading the cache succeeds");
        };
        let reader = cache_reader_of(&stage.plan).expect("the reader is restored");
        assert_eq!(
            reader.partition.len(),
            1,
            "the declared partition count holds"
        );
        let locations: Vec<_> = reader.partition.iter().flatten().collect();
        assert_eq!(locations.len(), 2, "every rebuilt location is read once");
        assert!(
            locations
                .iter()
                .all(|loc| loc.executor_meta.id == "executor-new")
        );
        // The finished task's output from before the rollback is not kept:
        // each task of the re-run is in the job's output once.
        let keys = location_keys(&graph.output_locations());
        assert_eq!(
            keys,
            (0..keys.len()).map(|task| (0, task)).collect::<Vec<_>>()
        );
        Ok(())
    }
}
