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

use crate::cache::CACHE_DATA_LOST;
use crate::cluster::{BoundTask, ExecutorSlot, JobState, JobStateEventStream};
use crate::config::SchedulerConfig;
use crate::physical_optimizer::file_group_balance::BalanceAndPruneFileGroups;
use crate::planner::DefaultDistributedPlanner;
use crate::scheduler_server::event::{QueryStageSchedulerEvent, SubmitPlan};
use crate::scheduler_server::timestamp_millis;
use crate::state::aqe::AdaptiveExecutionGraph;
use crate::state::aqe::SchedulerExtensions;
use crate::state::aqe::adaptive_rules::AdaptiveRules;
use crate::state::distributed_explain::handle_explain_plan;
use crate::state::execution_graph::{
    ExecutionGraphBox, RunningTaskInfo, StaticExecutionGraph, TaskDescription,
};
use crate::state::execution_stage::ExecutionStage;
use crate::state::executor_manager::ExecutorManager;
use crate::state::holds_vcores;
use crate::state::pipelined_graph::PipelinedExecutionGraph;
use crate::state::pipelined_join_selection::{
    PipelinedJoinSelection, create_pipelined_physical_plan,
};
use crate::state::task_builder::restrict_plan_to_partitions;
use ballista_core::error::BallistaError;
use ballista_core::error::Result;
use ballista_core::execution_plans::compute_global_output_partition_ids;
use ballista_core::execution_plans::plan_algebra::PartitionSliceableResolver;
use ballista_core::extension::{SessionConfigExt, SessionConfigHelperExt};
use ballista_core::serde::BallistaCodec;
use ballista_core::serde::protobuf::{
    JobStatus, MultiTaskDefinition, TaskDefinition, TaskId, TaskStatus, job_status,
    task_status,
};
use ballista_core::serde::scheduler::{ExecutorMetadata, PartitionLocation, TaskKey};
use ballista_core::{JobId, JobStatusSubscriber};
use dashmap::DashMap;
use datafusion::execution::config::SessionConfig;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::logical_plan::AsLogicalPlan;
use datafusion_proto::physical_plan::AsExecutionPlan;
use datafusion_proto::protobuf::PhysicalPlanNode;
use log::{debug, error, info, trace, warn};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

type ActiveJobCache = Arc<DashMap<JobId, JobInfoCache>>;

/// Trait for launching tasks on executors.
///
/// Implementations handle the communication with executors to start task execution.
#[async_trait::async_trait]
pub trait TaskLauncher: Send + Sync + 'static {
    /// Launches the given tasks on the specified executor.
    ///
    /// `Ok` means the RPC was dispatched; the returned set holds job IDs the
    /// executor rejected and failed individually. `Err` is only for a
    /// transport-level failure of the whole RPC.
    async fn launch_tasks(
        &self,
        executor: &ExecutorMetadata,
        tasks: Vec<MultiTaskDefinition>,
        executor_manager: &ExecutorManager,
    ) -> Result<HashSet<JobId>>;
}

struct DefaultTaskLauncher {
    scheduler_endpoint: String,
}

impl DefaultTaskLauncher {
    pub fn new(scheduler_endpoint: String) -> Self {
        Self { scheduler_endpoint }
    }
}

#[async_trait::async_trait]
impl TaskLauncher for DefaultTaskLauncher {
    async fn launch_tasks(
        &self,
        executor: &ExecutorMetadata,
        tasks: Vec<MultiTaskDefinition>,
        executor_manager: &ExecutorManager,
    ) -> Result<HashSet<JobId>> {
        if log::max_level() >= log::Level::Info {
            let tasks_ids: Vec<String> = tasks
                .iter()
                .map(|task| {
                    let task_ids: Vec<u32> = task
                        .task_ids
                        .iter()
                        .map(|task_id| task_id.task_id)
                        .collect();
                    format!("{}/{}/{:?}", task.job_id, task.stage_id, task_ids)
                })
                .collect();
            debug!(
                "Launching multi task on executor {:?} for {:?}",
                executor.id, tasks_ids
            );
        }
        let res = executor_manager
            .launch_multi_task(&executor.id, tasks, self.scheduler_endpoint.clone())
            .await?;
        Ok(res)
    }
}

/// Manages task scheduling and execution for the Ballista scheduler.
///
/// The `TaskManager` is responsible for:
/// - Queuing and submitting jobs
/// - Tracking job and task status
/// - Launching tasks on executors
/// - Handling task failures and retries
/// - Managing the lifecycle of execution graphs
#[derive(Clone)]
pub struct TaskManager<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> {
    /// Persistent job state storage.
    state: Arc<dyn JobState>,
    /// Codec for serializing/deserializing logical and physical plans.
    codec: BallistaCodec<T, U>,
    /// Unique identifier for this scheduler instance.
    scheduler_id: String,
    /// Cache for active jobs curated by this scheduler.
    active_job_cache: ActiveJobCache,
    /// Push-scheduled reservations outlive stage retirement and job eviction.
    /// Only outstanding tasks are retained, without their plans or graphs.
    /// Entries are consumed by terminal reports, launch rejection or job
    /// cancellation, and discarded when the owning executor is lost.
    outstanding_task_reservations: Arc<DashMap<(String, TaskKey, usize), u32>>,
    /// Task launcher implementation.
    launcher: Arc<dyn TaskLauncher>,
    /// Maximum number of failure attempts for task-level retry before the task is considered failed
    task_max_failures: usize,
    /// Maximum number of failure attempts for stage-level retry before the stage is considered failed.
    stage_max_failures: usize,
    /// Resolver for nodes Ballista does not know. See
    /// [`SchedulerConfig::partition_sliceable_resolver`].
    partition_sliceable_resolver: Option<Arc<dyn PartitionSliceableResolver>>,
    /// See [`SchedulerConfig::adaptive_rules`].
    adaptive_rules: Option<Arc<dyn AdaptiveRules>>,
}

/// Contains the execution graph and cached data to improve performance
/// when scheduling tasks for the job.
#[derive(Clone)]
pub struct JobInfoCache {
    /// The execution graph for this job, protected by a read-write lock.
    pub execution_graph: Arc<RwLock<ExecutionGraphBox>>,
    /// Cached job status for quick access.
    pub status: Option<job_status::Status>,
}

impl JobInfoCache {
    /// Creates a new `JobInfoCache` from an execution graph.
    pub fn new(graph: ExecutionGraphBox) -> Self {
        let status = graph.status().status.clone();

        Self {
            execution_graph: Arc::new(RwLock::new(graph)),
            status,
        }
    }
}

/// What losing an executor requires of the jobs that were using it.
#[derive(Debug, Default)]
pub struct ExecutorLostOutcome {
    /// Running tasks to cancel, from stages rolled back for re-execution.
    pub tasks_to_cancel: Vec<RunningTaskInfo>,
    /// Jobs that must fail, with the reason and when they were queued.
    pub failed_jobs: Vec<(JobId, String, u64)>,
    /// Jobs whose stages wait for `DataFrame::cache()` data lost with the
    /// executor to be rebuilt, with the external stage ids of the lost reads.
    pub lost_inputs: Vec<(JobId, Vec<usize>)>,
}

/// Tracks stage state changes during task status updates.
///
/// This struct is used internally to batch stage state transitions
/// after processing task status updates.
#[derive(Clone)]
pub struct UpdatedStages {
    /// Stage IDs that have been resolved and are ready to run.
    pub resolved_stages: HashSet<usize>,
    /// Stage IDs that have completed successfully.
    pub successful_stages: HashSet<usize>,
    /// Stage IDs that have failed, mapped to their error messages.
    pub failed_stages: HashMap<usize, String>,
    /// Running stages that need to be rolled back, mapped to failure reasons.
    pub rollback_running_stages: HashMap<usize, HashSet<String>>,
    /// Successful stages that need to be re-run due to lost outputs.
    pub resubmit_successful_stages: HashSet<usize>,
}

impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> TaskManager<T, U> {
    /// Creates a new `TaskManager` with the default task launcher.
    pub fn new(
        state: Arc<dyn JobState>,
        codec: BallistaCodec<T, U>,
        scheduler_id: String,
        scheduler_endpoint: String,
        config: Arc<SchedulerConfig>,
    ) -> Self {
        Self::with_launcher(
            state,
            codec,
            scheduler_id,
            Arc::new(DefaultTaskLauncher::new(scheduler_endpoint)),
            config,
        )
    }

    /// Creates a new `TaskManager` that launches its tasks with `launcher`.
    pub(crate) fn with_launcher(
        state: Arc<dyn JobState>,
        codec: BallistaCodec<T, U>,
        scheduler_id: String,
        launcher: Arc<dyn TaskLauncher>,
        config: Arc<SchedulerConfig>,
    ) -> Self {
        Self {
            state,
            codec,
            scheduler_id,
            active_job_cache: Arc::new(DashMap::new()),
            outstanding_task_reservations: Arc::new(DashMap::new()),
            launcher,
            task_max_failures: config.task_max_failures,
            stage_max_failures: config.stage_max_failures,
            partition_sliceable_resolver: config.partition_sliceable_resolver.clone(),
            adaptive_rules: config.adaptive_rules.clone(),
        }
    }

    /// Enqueue a job for scheduling
    pub fn queue_job(
        &self,
        job_id: &JobId,
        job_name: &str,
        queued_at: u64,
    ) -> Result<()> {
        self.state.accept_job(job_id, job_name, queued_at)
    }

    /// Get the number of queued jobs. If it's big, then it means the scheduler is too busy.
    /// In normal case, it's better to be 0.
    pub fn pending_job_number(&self) -> usize {
        self.state.pending_job_number()
    }

    /// Get the number of running jobs.
    pub fn running_job_number(&self) -> usize {
        self.active_job_cache
            .iter()
            .filter(|job_info| {
                matches!(job_info.status, Some(job_status::Status::Running(_)))
            })
            .count()
    }

    /// Returns a stream of job state events from the configured state backend.
    pub async fn job_state_events(&self) -> Result<JobStateEventStream> {
        self.state.job_state_events().await
    }

    /// Generate an ExecutionGraph for the job and save it to the persistent state.
    /// By default, this job will be curated by the scheduler which receives it.
    /// Then we will also save it to the active execution graph
    ///
    /// Shared entry point for logical and physical submissions.
    pub async fn submit_plan(
        &self,
        job_id: &JobId,
        job_name: &str,
        ctx: Arc<SessionContext>,
        plan: &SubmitPlan,
        queued_at: u64,
        subscriber: Option<JobStatusSubscriber>,
    ) -> Result<()> {
        let mut planner = DefaultDistributedPlanner::new();
        let session_state = ctx.state();
        let session_config = session_state.config();
        let pipelined = session_config.ballista_execution_mode()?
            == ballista_core::config::ExecutionMode::Pipelined;

        // Semi join reduction needs the size of each candidate dimension, so it
        // runs here, before planning, rather than as an optimizer rule.
        let reduced_plan;
        let plan = match plan {
            SubmitPlan::Logical(logical_plan) => {
                reduced_plan = SubmitPlan::Logical(
                    ballista_core::optimizer::apply_semi_join_reduction(
                        &session_state,
                        logical_plan,
                    )
                    .await?,
                );
                &reduced_plan
            }
            SubmitPlan::Physical(_) => plan,
        };

        let mut graph = match plan {
            // A pipelined job plans with the static planner whatever the AQE
            // setting: AQE plans a stage only once the stages it reads have
            // finished, and a pipelined job runs them all at once.
            SubmitPlan::Logical(logical_plan) if pipelined => {
                debug!("Using the static query planner for pipelined job planning");
                let session_config = Arc::new(ctx.copied_config());
                let physical_plan =
                    create_pipelined_physical_plan(&ctx.state(), logical_plan).await?;
                let physical_plan = BalanceAndPruneFileGroups::new()
                    .optimize(physical_plan, session_config.options())?;
                let physical_plan =
                    handle_explain_plan(job_id, &ctx, logical_plan, physical_plan)
                        .await?;
                Box::new(PipelinedExecutionGraph::new(
                    &self.scheduler_id,
                    job_id,
                    job_name,
                    &ctx.session_id(),
                    physical_plan,
                    queued_at,
                    session_config,
                    &mut planner,
                    Some(logical_plan.display_indent().to_string()),
                )?) as ExecutionGraphBox
            }
            SubmitPlan::Physical(physical_plan) if pipelined => {
                let session_config = Arc::new(ctx.copied_config());
                let physical_plan = PipelinedJoinSelection::new()
                    .optimize(physical_plan.clone(), session_config.options())?;
                Box::new(PipelinedExecutionGraph::new(
                    &self.scheduler_id,
                    job_id,
                    job_name,
                    &ctx.session_id(),
                    physical_plan,
                    queued_at,
                    session_config,
                    &mut planner,
                    None,
                )?) as ExecutionGraphBox
            }
            SubmitPlan::Logical(logical_plan) => {
                if session_config.ballista_adaptive_query_planner_enabled() {
                    debug!("Using adaptive query planner (AQE) for job planning");
                    Box::new(
                        AdaptiveExecutionGraph::try_new(
                            &self.scheduler_id,
                            job_id,
                            job_name,
                            &ctx,
                            logical_plan,
                            queued_at,
                            self.scheduler_extensions(),
                        )
                        .await?,
                    ) as ExecutionGraphBox
                } else {
                    debug!("Using static query planner for job planning");
                    let session_config = Arc::new(ctx.copied_config());

                    let physical_plan =
                        ctx.state().create_physical_plan(logical_plan).await?;
                    let physical_plan = BalanceAndPruneFileGroups::new()
                        .optimize(physical_plan, session_config.options())?;
                    let physical_plan =
                        handle_explain_plan(job_id, &ctx, logical_plan, physical_plan)
                            .await?;

                    Box::new(StaticExecutionGraph::new(
                        &self.scheduler_id,
                        job_id,
                        job_name,
                        &ctx.session_id(),
                        physical_plan,
                        queued_at,
                        session_config,
                        &mut planner,
                        Some(logical_plan.display_indent().to_string()),
                    )?) as ExecutionGraphBox
                }
            }
            SubmitPlan::Physical(physical_plan) => {
                if session_config.ballista_adaptive_query_planner_enabled() {
                    debug!(
                        "Using adaptive query planner (AQE) for physical-plan job submission"
                    );
                    Box::new(AdaptiveExecutionGraph::try_new_from_physical(
                        &self.scheduler_id,
                        job_id,
                        job_name,
                        &ctx,
                        physical_plan.clone(),
                        queued_at,
                        self.scheduler_extensions(),
                    )?) as ExecutionGraphBox
                } else {
                    debug!("Using static query planner for physical-plan job submission");
                    let session_config = Arc::new(ctx.copied_config());

                    Box::new(StaticExecutionGraph::new(
                        &self.scheduler_id,
                        job_id,
                        job_name,
                        &ctx.session_id(),
                        physical_plan.clone(),
                        queued_at,
                        session_config,
                        &mut planner,
                        None,
                    )?) as ExecutionGraphBox
                }
            }
        };
        let string_plan =
            datafusion::physical_plan::displayable(graph.physical_plan().as_ref())
                .indent(false)
                .to_string();

        info!("Submitting execution graph for job_id [{job_id}]:\n{string_plan}");

        self.state
            .submit_job(job_id.to_owned(), &graph, subscriber)
            .await?;
        graph.revive();
        self.active_job_cache
            .insert(job_id.to_owned(), JobInfoCache::new(graph));

        Ok(())
    }

    /// What this scheduler adds to planning a job adaptively and to recovering
    /// it.
    fn scheduler_extensions(&self) -> SchedulerExtensions {
        SchedulerExtensions {
            physical_codec: self.codec.physical_extension_codec_arc(),
            adaptive_rules: self.adaptive_rules.clone(),
            task_max_failures: self.task_max_failures,
            stage_max_failures: self.stage_max_failures,
        }
    }

    /// Submit a logical plan for distributed execution.
    pub async fn submit_job(
        &self,
        job_id: &JobId,
        job_name: &str,
        ctx: Arc<SessionContext>,
        plan: &LogicalPlan,
        queued_at: u64,
        subscriber: Option<JobStatusSubscriber>,
    ) -> Result<()> {
        self.submit_plan(
            job_id,
            job_name,
            ctx,
            &SubmitPlan::Logical(plan.clone()),
            queued_at,
            subscriber,
        )
        .await
    }

    /// Submit an already-built physical plan for distributed execution. The plan
    /// goes through adaptive query planning (AQE) when
    /// `ballista.planner.adaptive.enabled` is set, and through the static
    /// distributed planner otherwise, like a logical submission.
    pub async fn submit_physical_plan(
        &self,
        job_id: &JobId,
        job_name: &str,
        ctx: Arc<SessionContext>,
        plan: Arc<dyn ExecutionPlan>,
        queued_at: u64,
        subscriber: Option<JobStatusSubscriber>,
    ) -> Result<()> {
        self.submit_plan(
            job_id,
            job_name,
            ctx,
            &SubmitPlan::Physical(plan),
            queued_at,
            subscriber,
        )
        .await
    }

    /// Returns a snapshot of currently running jobs from the cache.
    pub fn get_running_job_cache(&self) -> Arc<HashMap<JobId, JobInfoCache>> {
        let ret = self
            .active_job_cache
            .iter()
            .filter_map(|pair| {
                let (job_id, job_info) = pair.pair();
                if matches!(job_info.status, Some(job_status::Status::Running(_))) {
                    Some((job_id.clone(), job_info.clone()))
                } else {
                    None
                }
            })
            .collect::<HashMap<_, _>>();
        Arc::new(ret)
    }

    /// Get a list of jobs from the active cache only (running and queued jobs).
    ///
    /// Unlike [`Self::get_all_jobs`], this does not include completed or failed jobs
    /// that have been evicted from the cache. Prefer [`Self::get_all_jobs`] for a
    /// complete view.
    pub async fn get_running_jobs(&self) -> Result<Vec<JobOverview>> {
        let job_ids = self.state.get_jobs().await?;

        let mut jobs = vec![];
        for job_id in &job_ids {
            if let Some(cached) = self.get_active_execution_graph(job_id) {
                let graph = cached.read().await;
                jobs.push(graph.deref().into());
            } else {
                let overview = self.state
                    .get_job_overview(job_id)
                    .await?
                    .ok_or_else(|| BallistaError::Internal(format!("Error getting job overview, no execution graph found for job {job_id}")))?;
                jobs.push(overview);
            }
        }
        Ok(jobs)
    }

    /// Get all jobs optionally filtered by status.
    /// When `status` is None, returns all jobs regardless of status.
    pub async fn get_all_jobs(&self) -> Result<Vec<JobOverview>> {
        let job_ids = self.state.get_all_jobs().await?;

        let mut jobs = vec![];
        for job_id in &job_ids {
            if let Some(cached) = self.get_active_execution_graph(job_id) {
                let graph = cached.read().await;
                jobs.push(graph.deref().into());
            } else if let Some(overview) = self.state.get_job_overview(job_id).await? {
                jobs.push(overview);
            } else if let Some(job_status) = self.state.get_job_status(job_id).await? {
                let (start_time, end_time) = match &job_status.status {
                    Some(job_status::Status::Running(r)) => (r.started_at, 0),
                    Some(job_status::Status::Successful(s)) => (s.started_at, s.ended_at),
                    Some(job_status::Status::Failed(f)) => (f.started_at, f.ended_at),
                    // Queued jobs have no start or end time yet
                    _ => (0, 0),
                };
                jobs.push(JobOverview {
                    job_id: job_status.job_id.clone().into(),
                    job_name: job_status.job_name.clone(),
                    status: job_status,
                    start_time,
                    end_time,
                    num_stages: 0,
                    completed_stages: 0,
                });
            } else {
                warn!(
                    "Job {job_id} not found in active cache, execution graph, or job status"
                );
            }
        }
        Ok(jobs)
    }

    /// Get the status of of a job. First look in the active cache.
    /// If no one found, then in the Active/Completed jobs, and then in Failed jobs
    pub async fn get_job_status(&self, job_id: &JobId) -> Result<Option<JobStatus>> {
        if let Some(graph) = self.get_active_execution_graph(job_id) {
            let guard = graph.read().await;

            Ok(Some(guard.status().clone()))
        } else {
            self.state.get_job_status(job_id).await
        }
    }

    /// Get the execution graph of of a job. First look in the active cache.
    /// If no one found, then in the Active/Completed jobs.
    pub(crate) async fn get_job_execution_graph(
        &self,
        job_id: &JobId,
    ) -> Result<Option<ExecutionGraphBox>> {
        if let Some(cached) = self.get_active_execution_graph(job_id) {
            let guard = cached.read().await;

            Ok(Some(guard.deref().cloned()))
        } else {
            let graph = self.state.get_execution_graph(job_id).await?;

            Ok(graph)
        }
    }

    /// Get the session configuration for a job.
    pub async fn get_job_config(&self, job_id: &JobId) -> Result<Arc<SessionConfig>> {
        let graph = self
            .get_job_execution_graph(job_id)
            .await?
            .ok_or_else(|| BallistaError::General(format!("Job {job_id} not found")))?;

        Ok(graph.session_config())
    }

    /// Record the exact bind-time budget before dispatching any push tasks.
    /// Stage attempts are part of the identity because a rollback can reuse
    /// task ids. The executor is part of the identity so a stale report cannot
    /// release another executor's reservation.
    pub(crate) fn record_task_reservations(&self, tasks: &[BoundTask]) {
        for (executor_id, task) in tasks.iter().filter(|(_, t)| holds_vcores(t)) {
            self.outstanding_task_reservations
                .entry((
                    executor_id.clone(),
                    task.key.clone(),
                    task.stage_attempt_num,
                ))
                .or_insert(task.vcores_consumed);
        }
    }

    /// Consume reservations for terminal task reports exactly once, including
    /// reports received after the entire job graph has been evicted.
    pub(crate) fn take_vcores_for_statuses(
        &self,
        executor_id: &str,
        statuses: &[TaskStatus],
    ) -> u32 {
        statuses
            .iter()
            .filter(|status| {
                matches!(
                    status.status,
                    Some(
                        task_status::Status::Successful(_)
                            | task_status::Status::Failed(_)
                    )
                )
            })
            .filter_map(|status| {
                self.outstanding_task_reservations.remove(&(
                    executor_id.to_owned(),
                    TaskKey {
                        job_id: status.job_id.clone().into(),
                        stage_id: status.stage_id as usize,
                        task_id: status.task_id as usize,
                    },
                    status.stage_attempt_num as usize,
                ))
            })
            .map(|(_, vcores)| vcores)
            .sum()
    }

    /// Release a batch that could not be launched. Using the same ledger as
    /// terminal reports prevents rejection/cancellation races from refunding
    /// a reservation twice, and refunds multi-vcore tasks at their full weight.
    pub(crate) fn take_task_reservations(
        &self,
        executor_id: &str,
        tasks: &[TaskDescription],
    ) -> u32 {
        tasks
            .iter()
            .filter_map(|task| {
                self.outstanding_task_reservations.remove(&(
                    executor_id.to_owned(),
                    task.key.clone(),
                    task.stage_attempt_num,
                ))
            })
            .map(|(_, vcores)| vcores)
            .sum()
    }

    /// Return bound-but-never-launched tasks to pending in their job graphs.
    ///
    /// Complements [`Self::take_task_reservations`]: after a metadata miss
    /// the vcore budget is refunded, but the tasks themselves were already
    /// recorded as `Running` at bind time. Without this reset they stay
    /// stranded until the executor is lost (#2691).
    pub(crate) async fn reset_unlaunched_tasks(
        &self,
        executor_id: &str,
        tasks: &[TaskDescription],
    ) -> usize {
        let mut by_job: HashMap<JobId, Vec<&TaskDescription>> = HashMap::new();
        for task in tasks {
            by_job
                .entry(task.key.job_id.clone())
                .or_default()
                .push(task);
        }
        let mut reset = 0;
        for (job_id, job_tasks) in by_job {
            let Some(graph) = self.get_active_execution_graph(&job_id) else {
                warn!(
                    "Fail to find job {job_id} in the active cache while resetting unlaunched tasks"
                );
                continue;
            };
            let mut graph = graph.write().await;
            for task in job_tasks {
                if graph.reset_unlaunched_task(task, executor_id) {
                    reset += 1;
                }
            }
        }
        reset
    }

    /// Update given task statuses in the respective job and return a tuple containing:
    /// 1. A list of QueryStageSchedulerEvent to publish.
    /// 2. A list of reservations that can now be offered.
    pub(crate) async fn update_task_statuses(
        &self,
        executor: &ExecutorMetadata,
        task_status: Vec<TaskStatus>,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
        let mut job_updates: HashMap<String, Vec<TaskStatus>> = HashMap::new();
        for status in task_status {
            trace!("Task Update\n{status:?}");
            log_runtime_stats_arrival(executor, &status);
            let job_id = status.job_id.clone();
            let job_task_statuses = job_updates.entry(job_id).or_default();
            job_task_statuses.push(status);
        }

        let mut events: Vec<QueryStageSchedulerEvent> = vec![];
        for (job_id, statuses) in job_updates {
            let num_tasks = statuses.len();
            debug!("Updating {num_tasks} tasks in job {job_id}");

            // let graph = self.get_active_execution_graph(&job_id).await;
            let job_events = if let Some(cached) =
                self.get_active_execution_graph(&job_id.clone().into())
            {
                let mut graph = cached.write().await;
                // An error updating one job must not drop the other jobs'
                // updates. Fail that job, since skipping its updates would
                // leave it stuck, and continue with the next.
                match graph.update_task_status(
                    executor,
                    statuses,
                    self.task_max_failures,
                    self.stage_max_failures,
                ) {
                    Ok(events) => events,
                    Err(error) => match &graph.status().status {
                        Some(job_status::Status::Running(running)) => {
                            let queued_at = running.queued_at;
                            let fail_message =
                                format!("Failed to apply task status updates: {error}");
                            error!("Job {job_id}: {fail_message}");
                            // Fail the graph now, like the normal failure path,
                            // so a later update for this job is not applied and
                            // does not fail it a second time.
                            graph.fail_job(fail_message.clone());
                            vec![QueryStageSchedulerEvent::JobRunningFailed {
                                job_id: job_id.into(),
                                fail_message,
                                queued_at,
                                failed_at: timestamp_millis(),
                            }]
                        }
                        _ => {
                            warn!(
                                "Ignoring a task status update error for job {job_id}, which is no longer running: {error}"
                            );
                            vec![]
                        }
                    },
                }
            } else {
                // TODO Deal with curator changed case
                error!(
                    "Fail to find job {job_id} in the active cache and it may not be curated by this scheduler"
                );
                vec![]
            };

            for event in job_events {
                events.push(event);
            }
        }

        Ok(events)
    }

    /// Save a terminal job snapshot and remove it from the active cache.
    pub(crate) async fn persist_terminal_and_evict(
        &self,
        job_id: &JobId,
        snapshot: &ExecutionGraphBox,
    ) -> Result<()> {
        if let Some(mut job_info) = self.active_job_cache.get_mut(job_id) {
            job_info.status = snapshot.status().status.clone();
        }

        let save_result = self.state.save_job(job_id, snapshot).await;
        if let Err(error) = &save_result {
            warn!(
                "Failed to persist terminal state for job {job_id}; evicting the local cache entry: {error}"
            );
        }
        let _ = self.remove_active_execution_graph(job_id);
        save_result
    }

    /// Move a job from Active to Success and return the ids of its intermediate
    /// (non-final) stages so their shuffle data can be reclaimed immediately.
    /// Returns an empty vec if the job is not found or not successful.
    ///
    /// Vcores the job held for its whole life (a pipelined job's reservation)
    /// are handed to `release_reservation` before the terminal state is
    /// persisted, as in [`Self::abort_job`], so a failed save cannot strand
    /// them.
    pub(crate) async fn succeed_job<F, Fut>(
        &self,
        job_id: &JobId,
        release_reservation: F,
    ) -> Result<Vec<u32>>
    where
        F: FnOnce(Vec<ExecutorSlot>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        debug!("Moving job {job_id} from Active to Success");

        if let Some(graph) = self.get_active_execution_graph(job_id) {
            let (snapshot, intermediate_stage_ids, reservation) = {
                let mut graph = graph.write().await;
                if !graph.is_successful() {
                    error!("Job {job_id} has not finished and cannot be completed");
                    return Ok(vec![]);
                }
                let reservation = graph
                    .as_pipelined_mut()
                    .map(|graph| graph.take_reservation())
                    .unwrap_or_default();

                (graph.cloned(), graph.intermediate_stage_ids(), reservation)
            };

            let release_result = if reservation.is_empty() {
                Ok(())
            } else {
                release_reservation(reservation).await
            };
            let persist_result = self.persist_terminal_and_evict(job_id, &snapshot).await;
            persist_result?;
            release_result?;
            Ok(intermediate_stage_ids)
        } else {
            warn!("Fail to find job {job_id} in the cache");
            Ok(vec![])
        }
    }

    /// Mark a job as failed, cancel its running tasks, and persist terminal state.
    ///
    /// Task cancellation is invoked before persistence so executor work is
    /// stopped even when all terminal-state save attempts fail.
    pub(crate) async fn abort_job<F, Fut>(
        &self,
        job_id: &JobId,
        failure_reason: String,
        cancel_tasks: F,
    ) -> Result<usize>
    where
        F: FnOnce(Vec<RunningTaskInfo>, Vec<ExecutorSlot>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let Some(graph) = self.get_active_execution_graph(job_id) else {
            // TODO listen the job state update event and fix task cancelling
            warn!(
                "Fail to find job {job_id} in the cache, unable to cancel tasks for job, fail the job state only."
            );
            return Ok(0);
        };

        let (running_tasks, pending_tasks, snapshot, reservation) = {
            let mut guard = graph.write().await;
            let pending_tasks = guard.available_tasks();
            let running_tasks = guard.abort_running(failure_reason);
            // A pipelined job holds its vcores for its whole life rather than
            // per task, so they are released here instead of below.
            let reservation = guard
                .as_pipelined_mut()
                .map(|graph| graph.take_reservation())
                .unwrap_or_default();
            let snapshot = guard.cloned();
            if let Some(mut job_info) = self.active_job_cache.get_mut(job_id) {
                job_info.status = snapshot.status().status.clone();
            }
            (running_tasks, pending_tasks, snapshot, reservation)
        };

        // Preserve the existing eager cancellation refund, but consume the
        // same reservations as terminal reports. A late completion must not
        // refund them again. Retired tasks are not in `running_tasks` and keep
        // their reservations until they finish or their executor is lost.
        let mut freed: HashMap<String, u32> = HashMap::new();
        for task in &running_tasks {
            if let Some(ExecutionStage::Failed(stage)) =
                snapshot.stages().get(&task.stage_id)
                && let Some((_, vcores)) = self.outstanding_task_reservations.remove(&(
                    task.executor_id.clone(),
                    TaskKey {
                        job_id: task.job_id.clone(),
                        stage_id: task.stage_id,
                        task_id: task.task_id,
                    },
                    stage.stage_attempt_num,
                ))
            {
                *freed.entry(task.executor_id.clone()).or_default() += vcores;
            }
        }
        for (executor_id, vcores) in reservation {
            *freed.entry(executor_id).or_default() += vcores;
        }
        let freed_slots: Vec<ExecutorSlot> = freed.into_iter().collect();

        info!(
            "Cancelling {} running tasks for job {}",
            running_tasks.len(),
            job_id
        );

        let cancel_result = cancel_tasks(running_tasks, freed_slots).await;
        let persist_result = self.persist_terminal_and_evict(job_id, &snapshot).await;
        match (cancel_result, persist_result) {
            (Ok(()), Ok(())) => Ok(pending_tasks),
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Err(cancel_error), Err(persist_error)) => {
                Err(BallistaError::General(format!(
                    "Failed to cancel tasks for job {job_id}: {cancel_error}; failed to persist terminal state: {persist_error}"
                )))
            }
        }
    }

    /// Mark a unscheduled job as failed. This will create a key under the FailedJobs keyspace
    /// and remove the job from ActiveJobs or QueuedJobs
    pub async fn fail_unscheduled_job(
        &self,
        job_id: &JobId,
        failure_reason: String,
    ) -> Result<()> {
        self.state
            .fail_unscheduled_job(job_id, failure_reason)
            .await
    }

    /// Updates the job state and returns the number of new available tasks.
    pub async fn update_job(&self, job_id: &JobId) -> Result<usize> {
        debug!("Update active job {job_id}");
        if let Some(graph) = self.get_active_execution_graph(job_id) {
            let mut graph = graph.write().await;

            let curr_available_tasks = graph.available_tasks();

            graph.revive();
            let status = graph.status();
            debug!(
                "Saving status, job_id: [{}], status: {:?}",
                status.job_id, status.status
            );

            self.state.save_job(job_id, &graph).await?;

            let new_tasks = graph.available_tasks() - curr_available_tasks;

            Ok(new_tasks)
        } else {
            warn!("Fail to find job {job_id} in the cache");

            Ok(0)
        }
    }

    /// Handles executor loss by resetting affected tasks and stages.
    ///
    /// Returns the running tasks that need to be cancelled, the jobs that
    /// cannot survive the loss and must fail, with the reason, and the jobs
    /// whose stages now wait for `DataFrame::cache()` data to be rebuilt. A
    /// pipelined job must fail: its tasks stream to each other, so there is
    /// nothing to roll back to. So must a job that lost cache data and whose
    /// graph cannot resume after it is rebuilt. A job whose rollback itself
    /// fails is failed too: its graph is half-reset and can no longer make
    /// progress, and the remaining jobs still need their tasks back.
    pub async fn executor_lost(&self, executor_id: &str) -> Result<ExecutorLostOutcome> {
        // Its capacity has been removed, so there is nothing left to refund.
        // Do this even for evicted jobs and before a graph reset can fail.
        self.outstanding_task_reservations
            .retain(|(executor, _, _), _| executor != executor_id);
        let mut outcome = ExecutorLostOutcome::default();

        for pairs in self.active_job_cache.iter() {
            let (job_id, job_info) = pairs.pair();
            let mut graph = job_info.execution_graph.write().await;
            // Called for every pipelined job, so each drops the lost
            // executor's share of its reservation.
            let lost_pipelined = graph
                .as_pipelined_mut()
                .map(|pipelined| pipelined.lost_executor(executor_id));
            let reason = if !graph.recovers_external_inputs()
                && graph.reads_external_data_on(executor_id)
            {
                format!(
                    "Job {job_id} {CACHE_DATA_LOST} on executor {executor_id}; retry the query"
                )
            } else if let Some(Some(reason)) = lost_pipelined {
                reason
            } else {
                // The reset drops the executor's cache locations like any
                // other, and rolls back the stages reading them. A pipelined
                // job the loss leaves intact drops them only until it is
                // placed, and rolls nothing back.
                let waiting_before = graph.waiting_external_inputs();
                match graph.reset_stages_on_lost_executor(executor_id) {
                    Ok(reset) => {
                        if !reset.0.is_empty() {
                            outcome.tasks_to_cancel.extend(reset.1);
                        }
                        let inputs: Vec<usize> = graph
                            .waiting_external_inputs()
                            .into_iter()
                            .filter(|input| !waiting_before.contains(input))
                            .collect();
                        if !inputs.is_empty() {
                            outcome.lost_inputs.push((job_id.clone(), inputs));
                        }
                        continue;
                    }
                    // A failed rollback leaves the graph half-reset and it can
                    // never make progress again, so fail the job rather than
                    // hang it — and keep recovering the remaining jobs.
                    Err(e) => format!(
                        "Job {job_id} failed to roll back after the loss of \
                         executor {executor_id}: {e}"
                    ),
                }
            };
            let queued_at = match &graph.status().status {
                Some(job_status::Status::Running(running)) => running.queued_at,
                _ => 0,
            };
            outcome
                .failed_jobs
                .push((job_id.clone(), reason, queued_at));
        }

        Ok(outcome)
    }

    /// Provides `job_id`'s lost external input `input` again, at `locations`,
    /// and returns the events to post. Nothing to do if the job has ended.
    pub(crate) async fn resolve_external_input(
        &self,
        job_id: &JobId,
        input: usize,
        locations: Vec<Vec<PartitionLocation>>,
    ) -> Result<Vec<QueryStageSchedulerEvent>> {
        match self.get_active_execution_graph(job_id) {
            Some(graph) => graph.write().await.resolve_external_input(input, locations),
            None => Ok(vec![]),
        }
    }

    /// Retrieves the number of available tasks for the given job.
    ///
    /// The value returned is a point-in-time snapshot and may change immediately.
    pub async fn get_available_task_count(&self, job_id: &JobId) -> Result<usize> {
        if let Some(graph) = self.get_active_execution_graph(job_id) {
            let available_tasks = graph.read().await.available_tasks();
            Ok(available_tasks)
        } else {
            warn!("Fail to find job {job_id} in the cache");
            Ok(0)
        }
    }

    /// Prepares a task definition for a single task to be sent to an executor.
    ///
    /// The task's plan is rewritten to restrict leaves (Scan file_groups,
    /// ShuffleReader partitions) to this task's assigned slice, then encoded
    /// fresh. No shared-plan cache — each task gets its own bytes because
    /// each task's plan is different.
    ///
    /// Fails if the plan holds a leaf that cannot be restricted to the slice.
    pub fn prepare_task_definition(
        &self,
        task: TaskDescription,
    ) -> Result<TaskDefinition> {
        debug!("Preparing task definition for {task:?}");

        let job_id = task.key.job_id.clone();
        let stage_id = task.key.stage_id;

        if self.active_job_cache.get(&job_id).is_some() {
            let restricted = restrict_plan_to_partitions(
                task.plan.clone(),
                &task.global_input_partition_ids,
                self.partition_sliceable_resolver.as_deref(),
            )?;
            let mut plan_buf: Vec<u8> = vec![];
            let plan_proto = PhysicalPlanNode::try_from_physical_plan(
                restricted,
                self.codec.physical_extension_codec(),
            )?;
            plan_proto.try_encode(&mut plan_buf)?;

            let task_definition = TaskDefinition {
                task_id: task.key.task_id as u32,
                task_attempt_num: task.task_attempt as u32,
                job_id: job_id.into(),
                stage_id: stage_id as u32,
                stage_attempt_num: task.stage_attempt_num as u32,
                plan: plan_buf,
                session_id: task.session_id,
                launch_time: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64,
                props: task.session_config.to_key_value_pairs(),
                global_output_partition_ids: compute_global_output_partition_ids(
                    &task.plan,
                    &task.global_input_partition_ids,
                )
                .into_iter()
                .map(|pid| pid as u32)
                .collect(),
                vcores_consumed: task.vcores_consumed,
            };
            Ok(task_definition)
        } else {
            Err(BallistaError::General(format!(
                "Cannot prepare task definition for job {job_id} which is not in active cache"
            )))
        }
    }

    /// Launch the given tasks on the specified executor.
    ///
    /// Returns the jobs that cannot run: those whose task definitions could not
    /// be prepared here, each with the preparation error, and those the
    /// executor rejected. Tasks of the former were never sent anywhere and will
    /// never report a status, so the caller has to fail the job and refund the
    /// tasks' slots, exactly as for a rejection. `Err` is only for the launch
    /// RPC itself failing, which says the executor is sick, not the plan.
    pub(crate) async fn launch_multi_task(
        &self,
        executor: &ExecutorMetadata,
        tasks: Vec<Vec<TaskDescription>>,
        executor_manager: &ExecutorManager,
    ) -> Result<(HashMap<JobId, String>, HashSet<JobId>)> {
        let mut multi_tasks = vec![];
        let mut unprepared_jobs = HashMap::new();
        for stage_tasks in tasks {
            let job_id = stage_tasks.first().map(|task| task.key.job_id.clone());
            match self.prepare_multi_task_definition(stage_tasks) {
                Ok(stage_tasks) => multi_tasks.extend(stage_tasks),
                Err(e) => {
                    error!("Fail to prepare task definition: {e:?}");
                    unprepared_jobs.extend(job_id.map(|job_id| (job_id, e.to_string())));
                }
            }
        }

        let rejected_jobs = if multi_tasks.is_empty() {
            HashSet::new()
        } else {
            self.launcher
                .launch_tasks(executor, multi_tasks, executor_manager)
                .await?
        };

        Ok((unprepared_jobs, rejected_jobs))
    }

    /// Emit one `MultiTaskDefinition` per task. Previously grouped multiple
    /// tasks under one shared plan; now each task's plan is uniquely restricted
    /// to its assigned partition slice so we can't share encoding.
    fn prepare_multi_task_definition(
        &self,
        tasks: Vec<TaskDescription>,
    ) -> Result<Vec<MultiTaskDefinition>> {
        let [first_task, ..] = tasks.as_slice() else {
            return Err(BallistaError::General(
                "Cannot prepare multi task definition for an empty vec".to_string(),
            ));
        };
        let session_id = first_task.session_id.clone();
        let job_id = first_task.key.job_id.clone();
        let stage_id = first_task.key.stage_id;
        let stage_attempt_num = first_task.stage_attempt_num;

        if log::max_level() >= log::Level::Debug {
            let task_ids: Vec<usize> =
                tasks.iter().map(|task| task.key.task_id).collect();
            debug!(
                "Preparing multi task definition for tasks {task_ids:?} belonging to job stage {job_id}/{stage_id}"
            );
            trace!("With task details {tasks:?}");
        }

        if self.active_job_cache.get(&job_id).is_none() {
            return Err(BallistaError::General(format!(
                "Cannot prepare multi task definition for job {job_id} which is not in active cache"
            )));
        }

        let launch_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let codec = self.codec.physical_extension_codec();

        let props = first_task.session_config.to_key_value_pairs();
        let mut multi_tasks = Vec::with_capacity(tasks.len());
        for task in tasks {
            let restricted = restrict_plan_to_partitions(
                task.plan.clone(),
                &task.global_input_partition_ids,
                self.partition_sliceable_resolver.as_deref(),
            )?;
            let mut plan_buf: Vec<u8> = vec![];
            let plan_proto = PhysicalPlanNode::try_from_physical_plan(restricted, codec)?;
            plan_proto.try_encode(&mut plan_buf)?;
            let task_ids = vec![TaskId {
                task_id: task.key.task_id as u32,
                task_attempt_num: task.task_attempt as u32,
                global_output_partition_ids: compute_global_output_partition_ids(
                    &task.plan,
                    &task.global_input_partition_ids,
                )
                .into_iter()
                .map(|p| p as u32)
                .collect(),
                vcores_consumed: task.vcores_consumed,
            }];
            multi_tasks.push(MultiTaskDefinition {
                task_ids,
                job_id: job_id.clone().into(),
                stage_id: stage_id as u32,
                stage_attempt_num: stage_attempt_num as u32,
                plan: plan_buf,
                session_id: session_id.clone(),
                launch_time,
                props: props.clone(),
            });
        }
        Ok(multi_tasks)
    }

    /// Get the `ExecutionGraph` for the given job ID from cache
    pub(crate) fn get_active_execution_graph(
        &self,
        job_id: &JobId,
    ) -> Option<Arc<RwLock<ExecutionGraphBox>>> {
        self.active_job_cache
            .get(job_id)
            .as_deref()
            .map(|cached| cached.execution_graph.clone())
    }

    /// Remove the `ExecutionGraph` for the given job ID from cache
    pub(crate) fn remove_active_execution_graph(
        &self,
        job_id: &JobId,
    ) -> Option<Arc<RwLock<ExecutionGraphBox>>> {
        self.active_job_cache
            .remove(job_id)
            .map(|value| value.1.execution_graph)
    }

    /// Clean up a failed job in FailedJobs Keyspace by delayed clean_up_interval seconds
    pub(crate) fn clean_up_job_delayed(&self, job_id: JobId, clean_up_interval: u64) {
        if clean_up_interval == 0 {
            info!(
                "The interval is 0 and the clean up for the failed job state {job_id} will not triggered"
            );
            return;
        }

        let state = self.state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(clean_up_interval)).await;
            if let Err(err) = state.remove_job(&job_id).await {
                error!("Failed to delete job {job_id}: {err:?}");
            }
        });
    }
}

/// Summary information about a job for display purposes.
#[derive(Debug, PartialEq)]
pub struct JobOverview {
    /// Unique identifier for this job.
    pub job_id: JobId,
    /// Human-readable name for this job.
    pub job_name: String,
    /// Current status of the job.
    pub status: JobStatus,
    /// Timestamp when the job started.
    pub start_time: u64,
    /// Timestamp when the job ended (0 if still running).
    pub end_time: u64,
    /// Total number of stages in the job.
    pub num_stages: usize,
    /// Number of stages that have completed successfully.
    pub completed_stages: usize,
}

impl From<&ExecutionGraphBox> for JobOverview {
    fn from(value: &ExecutionGraphBox) -> Self {
        let completed_stages = value.completed_stages();

        Self {
            job_id: value.job_id().to_owned(),
            job_name: value.job_name().to_owned(),
            status: value.status().clone(),
            start_time: value.start_time(),
            end_time: value.end_time(),
            num_stages: value.stage_count(),
            completed_stages,
        }
    }
}

/// Log any `RuntimeStatsReport`s that arrived with this task status. For
/// now this is proof-of-life for the wire — the reports flow from
/// executor to scheduler and land here observably. The per-stage
/// accumulator + merged-quantile-cut logging comes in a follow-up commit;
/// this hook is what verifies the plumbing works against a live cluster.
fn log_runtime_stats_arrival(
    executor: &ExecutorMetadata,
    status: &ballista_core::serde::protobuf::TaskStatus,
) {
    use ballista_core::serde::protobuf::task_status::Status;
    let Some(Status::Successful(successful)) = status.status.as_ref() else {
        return;
    };
    if successful.runtime_stats.is_empty() {
        return;
    }
    for (report_idx, report) in successful.runtime_stats.iter().enumerate() {
        let non_empty_partitions =
            report.partitions.iter().filter(|p| p.row_count > 0).count();
        let total_rows: u64 = report.partitions.iter().map(|p| p.row_count).sum();
        let ranged_partitions = report
            .partitions
            .iter()
            .filter(|p| !p.key_min.is_empty() && !p.key_max.is_empty())
            .count();
        // Counted rather than assumed: an entry whose range never got filled
        // in would route no files, and nothing else here would say so.
        debug!(
            "RuntimeStats arrival: executor={} job={} stage={} task={} \
             report[{}] order_by_len={} partitions={} non_empty={} \
             total_rows={} key_ranges={}/{} sort_key_sketch={}",
            executor.id,
            status.job_id,
            status.stage_id,
            status.task_id,
            report_idx,
            report.order_by.len(),
            report.partitions.len(),
            non_empty_partitions,
            total_rows,
            ranged_partitions,
            report.partitions.len(),
            describe_sort_key_sketch(report),
        );
    }
}

/// Decode the report's merged [`SortKeySketch`] far enough to say what
/// arrived. Rebuilding it here is the point: a byte count proves the field
/// crossed, where a decoded count and range prove it survived.
///
/// Any failure is described rather than propagated — this is a log line, and
/// the query's data was already produced correctly.
///
/// [`SortKeySketch`]: ballista_core::sort_key::SortKeySketch
fn describe_sort_key_sketch(
    report: &ballista_core::serde::protobuf::RuntimeStatsReport,
) -> String {
    use ballista_core::sort_key::SortKeySketch;
    use datafusion::arrow::compute::SortOptions;

    let Some(state) = report.sketch.as_ref() else {
        return "none".to_string();
    };
    // The key's direction and NULL placement are not in the sketch — they
    // live once here, in the tag that says which expression it describes.
    let Some(first) = report.order_by.first() else {
        return "undescribable (sketch present with an empty order_by tag)".to_string();
    };
    let options = SortOptions {
        descending: !first.asc,
        nulls_first: first.nulls_first,
    };
    match SortKeySketch::try_from_proto(state, options) {
        Ok(sketch) => format!(
            "{{bytes={} k={} count={} nulls={} min={:?} max={:?}}}",
            state.levels.len(),
            state.k,
            sketch.count(),
            sketch.null_count(),
            sketch.value_min(),
            sketch.value_max(),
        ),
        Err(e) => format!("undecodable ({e})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::JobStateEventStream;
    use crate::cluster::memory::InMemoryJobState;
    use crate::state::execution_graph::ExecutionGraph;
    use crate::test_utils::{
        drain_tasks_with_executor, fail_plan_rewrites, join_aggregate_sort_logical_plan,
        mock_completed_task, mock_executor,
        revive_graph_and_complete_next_stage_with_executor, test_aggregation_plan,
        test_aggregation_plan_with_job_id,
    };
    use ballista_core::serde::protobuf::job_status::Status;
    use ballista_core::serde::protobuf::task_status;
    use ballista_core::utils::{default_config_producer, default_session_builder};
    use datafusion_proto::protobuf::LogicalPlanNode;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;
    use tokio::time::timeout;

    struct BlockingJobState {
        inner: InMemoryJobState,
        save_started: Notify,
        allow_save: Notify,
        failures_remaining: AtomicUsize,
        save_attempts: AtomicUsize,
    }

    impl BlockingJobState {
        fn new() -> Self {
            Self {
                inner: InMemoryJobState::new(
                    "test-scheduler",
                    Arc::new(default_session_builder),
                    Arc::new(default_config_producer),
                ),
                save_started: Notify::new(),
                allow_save: Notify::new(),
                failures_remaining: AtomicUsize::new(0),
                save_attempts: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl JobState for BlockingJobState {
        fn accept_job(
            &self,
            job_id: &JobId,
            job_name: &str,
            queued_at: u64,
        ) -> Result<()> {
            self.inner.accept_job(job_id, job_name, queued_at)
        }

        fn pending_job_number(&self) -> usize {
            self.inner.pending_job_number()
        }

        async fn submit_job(
            &self,
            job_id: JobId,
            graph: &ExecutionGraphBox,
            subscriber: Option<JobStatusSubscriber>,
        ) -> Result<()> {
            self.inner.submit_job(job_id, graph, subscriber).await
        }

        async fn get_jobs(&self) -> Result<HashSet<JobId>> {
            self.inner.get_jobs().await
        }

        async fn get_all_jobs(&self) -> Result<HashSet<JobId>> {
            self.inner.get_all_jobs().await
        }

        async fn get_job_status(&self, job_id: &JobId) -> Result<Option<JobStatus>> {
            self.inner.get_job_status(job_id).await
        }

        async fn get_execution_graph(
            &self,
            job_id: &JobId,
        ) -> Result<Option<ExecutionGraphBox>> {
            self.inner.get_execution_graph(job_id).await
        }

        async fn save_job(
            &self,
            job_id: &JobId,
            graph: &ExecutionGraphBox,
        ) -> Result<()> {
            let attempt = self.save_attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                self.save_started.notify_one();
                self.allow_save.notified().await;
            }
            // `fetch_update` is deprecated in favour of `try_update` from Rust
            // 1.99, which is newer than the workspace MSRV.
            #[allow(deprecated)]
            let inject_failure = self
                .failures_remaining
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok();
            if inject_failure {
                return Err(BallistaError::General("injected save failure".to_string()));
            }
            self.inner.save_job(job_id, graph).await
        }

        async fn fail_unscheduled_job(
            &self,
            job_id: &JobId,
            reason: String,
        ) -> Result<()> {
            self.inner.fail_unscheduled_job(job_id, reason).await
        }

        async fn remove_job(&self, job_id: &JobId) -> Result<()> {
            self.inner.remove_job(job_id).await
        }

        async fn try_acquire_job(
            &self,
            job_id: &JobId,
        ) -> Result<Option<ExecutionGraphBox>> {
            self.inner.try_acquire_job(job_id).await
        }

        async fn job_state_events(&self) -> Result<JobStateEventStream> {
            self.inner.job_state_events().await
        }

        async fn create_or_update_session(
            &self,
            session_id: &str,
            config: &SessionConfig,
        ) -> Result<Arc<SessionContext>> {
            self.inner
                .create_or_update_session(session_id, config)
                .await
        }

        async fn new_context(
            &self,
            session_id: &str,
            config: &SessionConfig,
        ) -> Result<Arc<SessionContext>> {
            self.inner.new_context(session_id, config).await
        }

        async fn remove_session(&self, session_id: &str) -> Result<()> {
            self.inner.remove_session(session_id).await
        }

        fn produce_config(&self) -> SessionConfig {
            self.inner.produce_config()
        }
    }

    type TestTaskManager = TaskManager<LogicalPlanNode, PhysicalPlanNode>;

    async fn setup_job(
        successful: bool,
    ) -> Result<(
        TestTaskManager,
        Arc<BlockingJobState>,
        JobId,
        Arc<RwLock<ExecutionGraphBox>>,
    )> {
        let state = Arc::new(BlockingJobState::new());
        let job_state: Arc<dyn JobState> = state.clone();
        let manager = TaskManager::new(
            job_state,
            BallistaCodec::default(),
            "test-scheduler".to_string(),
            "localhost:50050".to_string(),
            Arc::new(SchedulerConfig::default()),
        );

        let graph: ExecutionGraphBox = Box::new(test_aggregation_plan(2).await);
        let job_id = graph.job_id().to_owned();
        state.accept_job(&job_id, graph.job_name(), 0)?;
        state.submit_job(job_id.clone(), &graph, None).await?;

        manager
            .active_job_cache
            .insert(job_id.clone(), JobInfoCache::new(graph));
        let active_graph = manager
            .get_active_execution_graph(&job_id)
            .expect("job should be active");

        if successful {
            // Complete the graph after it is cached. `JobInfoCache::status` still
            // contains Running until terminal persistence updates it.
            let mut graph = active_graph.write().await;
            let executor = mock_executor("executor-1".to_string());
            drain_tasks_with_executor(graph.as_mut(), &executor)?;
            graph.succeed_job()?;
        }

        Ok((manager, state, job_id, active_graph))
    }

    #[tokio::test]
    async fn retired_task_refunds_vcores_after_successful_job_eviction() -> Result<()> {
        use crate::cluster::bind_task_bias;
        use crate::state::execution_graph::ExecutionGraph;
        use ballista_core::serde::protobuf::AvailableVcores;

        let mut config = SessionConfig::new().with_target_partitions(2);
        config
            .options_mut()
            .optimizer
            .enable_round_robin_repartition = false;
        let ctx = SessionContext::new_with_config(config);
        let plan = join_aggregate_sort_logical_plan();
        let job_id: JobId = "retired-task-refund".into();
        let mut graph = AdaptiveExecutionGraph::try_new(
            "scheduler",
            &job_id,
            "",
            &ctx,
            &plan,
            0,
            SchedulerExtensions::default(),
        )
        .await?;
        graph.revive();
        let graph: ExecutionGraphBox = Box::new(graph);
        let state = Arc::new(InMemoryJobState::new(
            "scheduler".to_string(),
            Arc::new(default_session_builder),
            Arc::new(default_config_producer),
        ));
        state.accept_job(&job_id, "", 0)?;
        state.submit_job(job_id.clone(), &graph, None).await?;
        let manager = TestTaskManager::new(
            state,
            BallistaCodec::default(),
            "scheduler".to_string(),
            "localhost:50050".to_string(),
            Arc::new(SchedulerConfig::default()),
        );
        manager
            .active_job_cache
            .insert(job_id.clone(), JobInfoCache::new(graph));
        let executor = mock_executor("executor-1".to_string());
        let mut budget = AvailableVcores {
            executor_id: executor.id.clone(),
            vcores: 4,
        };
        let mut bound =
            bind_task_bias(vec![&mut budget], manager.get_running_job_cache(), |_| {
                false
            })
            .await;
        assert!(bound.len() >= 2, "both join inputs must be in flight");
        manager.record_task_reservations(&bound);
        let (_, held) = bound.remove(0);
        let held_vcores = held.vcores_consumed;
        assert!(held_vcores > 0);
        let late = mock_completed_task(held.clone(), &executor.id);

        for _ in 0..20 {
            let statuses: Vec<_> = bound
                .into_iter()
                .map(|(_, task)| {
                    let mut status = mock_completed_task(task, &executor.id);
                    if let Some(task_status::Status::Successful(successful)) =
                        &mut status.status
                    {
                        // The empty sibling makes the held join input redundant.
                        for partition in &mut successful.partitions {
                            partition.num_rows = 0;
                            partition.num_batches = 0;
                            partition.num_bytes = 0;
                        }
                    }
                    status
                })
                .collect();
            budget.vcores += manager.take_vcores_for_statuses(&executor.id, &statuses);
            manager.update_task_statuses(&executor, statuses).await?;
            let active = manager.get_active_execution_graph(&job_id).unwrap();
            let mut graph = active.write().await;
            if graph.is_successful() {
                assert!(!graph.stages().contains_key(&held.key.stage_id));
                break;
            }
            graph.revive();
            drop(graph);
            bound = bind_task_bias(
                vec![&mut budget],
                manager.get_running_job_cache(),
                |_| false,
            )
            .await;
            assert!(!bound.is_empty(), "job must progress without the held task");
            manager.record_task_reservations(&bound);
        }
        assert!(
            manager
                .get_active_execution_graph(&job_id)
                .unwrap()
                .read()
                .await
                .is_successful()
        );
        assert_eq!(budget.vcores, 4 - held_vcores);
        manager.succeed_job(&job_id, |_| async { Ok(()) }).await?;
        assert!(manager.get_active_execution_graph(&job_id).is_none());
        assert_eq!(manager.outstanding_task_reservations.len(), 1);

        // Production refunds before updating the (now evicted) execution graph.
        let refunded =
            manager.take_vcores_for_statuses(&executor.id, &[late.clone(), late.clone()]);
        assert_eq!(refunded, held_vcores);
        budget.vcores += refunded;
        assert_eq!(budget.vcores, 4, "all executor capacity must be restored");
        assert_eq!(
            manager.take_vcores_for_statuses(&executor.id, std::slice::from_ref(&late)),
            0
        );
        assert!(manager.outstanding_task_reservations.is_empty());
        assert!(
            manager
                .update_task_statuses(&executor, vec![late])
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn task_status_error_does_not_drop_other_jobs_updates() -> Result<()> {
        let (manager, _, _, invalid_graph) = setup_job(false).await?;
        let executor = mock_executor("executor-1".to_string());
        let invalid_task = invalid_graph
            .write()
            .await
            .pop_next_task(&executor.id)?
            .expect("job should have a task to assign");
        let mut invalid_status = mock_completed_task(invalid_task, &executor.id);
        invalid_status.stage_id = u32::MAX;

        let mut valid_graph: ExecutionGraphBox =
            Box::new(test_aggregation_plan_with_job_id(2, &"valid-job".into()).await);
        let valid_job_id = valid_graph.job_id().clone();
        let valid_task = valid_graph
            .pop_next_task(&executor.id)?
            .expect("other job should have a task to assign");
        let stage_id = valid_task.key.stage_id;
        let task_id = valid_task.key.task_id;
        let valid_status = mock_completed_task(valid_task, &executor.id);
        manager
            .active_job_cache
            .insert(valid_job_id.clone(), JobInfoCache::new(valid_graph));

        let (invalid_job_id, invalid_queued_at) = {
            let graph = invalid_graph.read().await;
            let queued_at = match &graph.status().status {
                Some(job_status::Status::Running(running)) => running.queued_at,
                other => panic!("job should be running, got {other:?}"),
            };
            (graph.job_id().clone(), queued_at)
        };
        let events = manager
            .update_task_statuses(&executor, vec![invalid_status.clone(), valid_status])
            .await?;

        // The job whose update failed is failed instead of left waiting.
        assert!(events.iter().any(|event| matches!(
            event,
            QueryStageSchedulerEvent::JobRunningFailed { job_id, fail_message, queued_at, .. }
                if *job_id == invalid_job_id
                    && *queued_at == invalid_queued_at
                    && fail_message.contains("Invalid stage ID")
        )));
        assert!(!events.iter().any(|event| matches!(
            event,
            QueryStageSchedulerEvent::JobRunningFailed { job_id, .. }
                if *job_id == valid_job_id
        )));

        // The graph is failed right away, so another update that errors for
        // the same job does not fail it a second time.
        assert!(matches!(
            invalid_graph.read().await.status().status,
            Some(job_status::Status::Failed(_))
        ));
        let events = manager
            .update_task_statuses(&executor, vec![invalid_status])
            .await?;
        assert!(!events.iter().any(|event| matches!(
            event,
            QueryStageSchedulerEvent::JobRunningFailed { .. }
        )));

        let graph = manager
            .get_active_execution_graph(&valid_job_id)
            .expect("other job should remain active");
        let graph = graph.read().await;
        let task_info = &graph.stages()[&stage_id]
            .task_infos()
            .expect("assigned stage should have task information")[task_id];
        assert!(matches!(
            task_info.task_status,
            task_status::Status::Successful(_)
        ));
        Ok(())
    }

    /// Builds a two-stage aggregation graph whose first stage completed on
    /// `executor` and whose second stage has a task running on it, so losing
    /// the executor forces the second stage to roll back.
    async fn graph_with_stage_two_running_on(
        job_id: &JobId,
        executor: &ExecutorMetadata,
    ) -> Result<StaticExecutionGraph> {
        let mut graph = test_aggregation_plan_with_job_id(2, job_id).await;
        revive_graph_and_complete_next_stage_with_executor(&mut graph, executor)?;
        graph.revive();
        graph
            .pop_next_task(&executor.id)?
            .expect("second stage should have a task to assign");
        Ok(graph)
    }

    /// Makes the running stage of `graph` impossible to roll back by wrapping
    /// its plan in a node whose rewrite always fails.
    fn fail_running_stage_rollback(graph: &mut StaticExecutionGraph) {
        let running_stage_id = graph
            .stages()
            .iter()
            .find_map(|(stage_id, stage)| {
                matches!(stage, ExecutionStage::Running(_)).then_some(*stage_id)
            })
            .expect("graph should have a running stage");
        match graph.stages_mut().get_mut(&running_stage_id) {
            Some(ExecutionStage::Running(stage)) => {
                fail_plan_rewrites(&mut stage.plan);
            }
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn executor_lost_fails_job_instead_of_hanging_when_rollback_fails() -> Result<()>
    {
        let (manager, _, _, _) = setup_job(false).await?;
        let dead = mock_executor("executor-dead".to_string());

        let mut graph =
            graph_with_stage_two_running_on(&"doomed-job".into(), &dead).await?;
        fail_running_stage_rollback(&mut graph);
        let job_id = graph.job_id().clone();
        manager
            .active_job_cache
            .insert(job_id.clone(), JobInfoCache::new(Box::new(graph)));

        let outcome = manager.executor_lost(&dead.id).await?;

        let (_, reason, _) = outcome
            .failed_jobs
            .iter()
            .find(|(failed_id, _, _)| *failed_id == job_id)
            .expect("job whose rollback failed should be failed, not left hanging");
        assert!(reason.contains("failed to roll back"));
        Ok(())
    }

    #[tokio::test]
    async fn executor_lost_recovers_other_jobs_when_one_rollback_fails() -> Result<()> {
        let (manager, _, _, _) = setup_job(false).await?;
        let dead = mock_executor("executor-dead".to_string());

        let mut doomed_graph =
            graph_with_stage_two_running_on(&"doomed-job".into(), &dead).await?;
        fail_running_stage_rollback(&mut doomed_graph);
        let doomed_job_id = doomed_graph.job_id().clone();
        manager.active_job_cache.insert(
            doomed_job_id.clone(),
            JobInfoCache::new(Box::new(doomed_graph)),
        );

        let survivor_graph =
            graph_with_stage_two_running_on(&"survivor-job".into(), &dead).await?;
        let survivor_job_id = survivor_graph.job_id().clone();
        manager.active_job_cache.insert(
            survivor_job_id.clone(),
            JobInfoCache::new(Box::new(survivor_graph)),
        );

        let outcome = manager.executor_lost(&dead.id).await?;

        assert!(
            outcome
                .failed_jobs
                .iter()
                .any(|(job_id, _, _)| *job_id == doomed_job_id),
            "doomed job should be failed"
        );
        assert!(
            outcome
                .failed_jobs
                .iter()
                .all(|(job_id, _, _)| *job_id != survivor_job_id),
            "survivor job should not be failed"
        );

        let graph = manager
            .get_active_execution_graph(&survivor_job_id)
            .expect("survivor job should remain active");
        let graph = graph.read().await;
        assert!(
            graph
                .stages()
                .values()
                .any(|stage| matches!(stage, ExecutionStage::UnResolved(_))),
            "survivor job's second stage should roll back to unresolved"
        );
        Ok(())
    }

    #[tokio::test]
    async fn executor_lost_fails_adaptive_job_at_the_configured_limits() -> Result<()> {
        // Each time, the second stage loses a task, and its input if it is on
        // the same executor.
        let task_limit = SchedulerConfig {
            task_max_failures: 2,
            stage_max_failures: 1,
            ..Default::default()
        };
        let stage_limit = SchedulerConfig {
            stage_max_failures: 2,
            ..Default::default()
        };
        for (config, lose_input, expected) in [
            (task_limit, false, "in Stage 1 failed 2 times"),
            (stage_limit, true, "Stage 1 has failed 2 times"),
        ] {
            let manager = TestTaskManager::new(
                Arc::new(BlockingJobState::new()),
                BallistaCodec::default(),
                "test-scheduler".to_string(),
                "localhost:50050".to_string(),
                Arc::new(config),
            );
            let session = SessionConfig::new_with_ballista()
                .with_ballista_adaptive_query_planner(true)
                .with_target_partitions(2);
            let ctx = Arc::new(SessionContext::new_with_config(session));
            let sql = "select a, count(*) from (values (1), (2)) as t (a) group by a";
            let plan = ctx.sql(sql).await?.into_optimized_plan()?;
            let job_id = "adaptive-job".into();
            manager.queue_job(&job_id, "", 0)?;
            manager.submit_job(&job_id, "", ctx, &plan, 0, None).await?;
            let graph = manager.get_active_execution_graph(&job_id).unwrap();

            let mut failed_jobs = vec![];
            for dead in ["executor-1", "executor-2"] {
                assert!(failed_jobs.is_empty(), "{failed_jobs:?}");
                let mut graph = graph.write().await;
                let first = if lose_input { dead } else { "executor-3" };
                if graph.completed_stages() == 0 {
                    let executor = mock_executor(first.to_string());
                    revive_graph_and_complete_next_stage_with_executor(
                        graph.as_mut(),
                        &executor,
                    )?;
                }
                graph.revive();
                while let Some(task) = graph.pop_next_task(dead)? {
                    assert_eq!(task.key.stage_id, 1);
                }
                drop(graph);
                failed_jobs = manager.executor_lost(dead).await?.failed_jobs;
            }

            let [(failed, reason, _)] = &failed_jobs[..] else {
                panic!("{failed_jobs:?}");
            };
            assert_eq!(*failed, job_id);
            assert!(reason.contains(expected), "{reason}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn successful_job_stays_visible_and_unlocked_until_persisted() -> Result<()> {
        let (manager, state, job_id, active_graph) = setup_job(true).await?;
        let manager_for_save = manager.clone();
        let job_id_for_save = job_id.clone();
        let save = tokio::spawn(async move {
            manager_for_save
                .succeed_job(&job_id_for_save, |_| async { Ok(()) })
                .await
        });

        timeout(Duration::from_secs(1), state.save_started.notified())
            .await
            .expect("terminal save should start");

        let status = manager
            .get_job_status(&job_id)
            .await?
            .expect("successful job should remain visible during persistence");
        assert!(matches!(status.status, Some(Status::Successful(_))));
        assert!(!manager.get_running_job_cache().contains_key(&job_id));
        assert_eq!(manager.running_job_number(), 0);

        let graph_guard = timeout(Duration::from_secs(1), active_graph.write())
            .await
            .expect("graph lock must not be held across persistence");
        drop(graph_guard);

        state.allow_save.notify_one();
        save.await.expect("succeed_job task should not panic")?;

        assert!(manager.get_active_execution_graph(&job_id).is_none());
        let persisted = state
            .get_job_status(&job_id)
            .await?
            .expect("successful status should be persisted");
        assert!(matches!(persisted.status, Some(Status::Successful(_))));
        Ok(())
    }

    /// A pipelined job's reservation is handed back even when its terminal
    /// state cannot be saved: it has already been taken from the graph, so
    /// nothing else would release it.
    #[tokio::test]
    async fn failed_terminal_save_still_releases_a_pipelined_reservation() -> Result<()> {
        use crate::state::execution_graph::ExecutionGraph;
        use crate::state::pipelined_graph::{PlacementDecision, plan_placement};
        use crate::test_utils::{pipelined_graph_from_physical, test_join_plan};
        use ballista_core::serde::protobuf::AvailableVcores;

        let state = Arc::new(BlockingJobState::new());
        state.failures_remaining.store(1, Ordering::SeqCst);
        let job_state: Arc<dyn JobState> = state.clone();
        let manager: TestTaskManager = TaskManager::new(
            job_state,
            BallistaCodec::default(),
            "test-scheduler".to_string(),
            "localhost:50050".to_string(),
            Arc::new(SchedulerConfig::default()),
        );

        let mut graph = pipelined_graph_from_physical(
            test_join_plan(4).await.physical_plan(),
            SessionConfig::new_with_ballista(),
        );
        let available: Vec<AvailableVcores> = ["a", "b"]
            .into_iter()
            .map(|id| AvailableVcores {
                executor_id: id.to_owned(),
                vcores: 4,
            })
            .collect();
        let PlacementDecision::Fits(placement) =
            plan_placement(&graph.placement_requirements().unwrap(), &available, 8, 0)
        else {
            panic!("the job should fit");
        };
        let executors = ["a", "b"]
            .into_iter()
            .map(|id| (id.to_owned(), mock_executor(id.to_owned())))
            .collect();
        for (executor_id, task) in graph.place(&placement, &executors)? {
            graph.update_task_status(
                &mock_executor(executor_id.clone()),
                vec![mock_completed_task(task, &executor_id)],
                1,
                1,
            )?;
        }
        assert!(graph.is_successful());

        let job_id = graph.job_id().clone();
        let graph: ExecutionGraphBox = Box::new(graph);
        state.accept_job(&job_id, "", 0)?;
        state.submit_job(job_id.clone(), &graph, None).await?;
        manager
            .active_job_cache
            .insert(job_id.clone(), JobInfoCache::new(graph));

        let released: Arc<parking_lot::Mutex<Vec<ExecutorSlot>>> = Arc::default();
        let recorder = released.clone();
        let save = tokio::spawn(async move {
            manager
                .succeed_job(&job_id, |reservation| async move {
                    recorder.lock().extend(reservation);
                    Ok(())
                })
                .await
        });
        timeout(Duration::from_secs(1), state.save_started.notified())
            .await
            .expect("terminal save should start");
        state.allow_save.notify_one();
        assert!(save.await.expect("succeed_job should not panic").is_err());

        let mut released = released.lock().clone();
        released.sort();
        assert!(!released.is_empty());
        assert_eq!(released, placement.reservation);
        Ok(())
    }

    #[tokio::test]
    async fn failed_terminal_save_is_not_retried_and_evicts_local_cache() -> Result<()> {
        let (manager, state, job_id, active_graph) = setup_job(true).await?;
        state.failures_remaining.store(1, Ordering::SeqCst);
        let manager_for_save = manager.clone();
        let job_id_for_save = job_id.clone();
        let save = tokio::spawn(async move {
            manager_for_save
                .succeed_job(&job_id_for_save, |_| async { Ok(()) })
                .await
        });

        timeout(Duration::from_secs(1), state.save_started.notified())
            .await
            .expect("terminal save should start");
        assert!(manager.get_active_execution_graph(&job_id).is_some());
        assert_eq!(manager.running_job_number(), 0);
        state.allow_save.notify_one();
        assert!(
            save.await
                .expect("succeed_job task should not panic")
                .is_err()
        );

        assert_eq!(state.save_attempts.load(Ordering::SeqCst), 1);
        assert!(manager.get_active_execution_graph(&job_id).is_none());
        assert_eq!(manager.running_job_number(), 0);
        let authoritative_status = manager
            .get_job_status(&job_id)
            .await?
            .expect("shared status should remain available after local eviction");
        assert!(matches!(
            authoritative_status.status,
            Some(Status::Running(_))
        ));

        let graph_guard = timeout(Duration::from_secs(1), active_graph.write())
            .await
            .expect("graph lock must be released after a failed save");
        drop(graph_guard);
        Ok(())
    }

    #[tokio::test]
    async fn aborted_tasks_are_cancelled_before_terminal_persistence() -> Result<()> {
        let (manager, state, job_id, active_graph) = setup_job(false).await?;
        let executor = mock_executor("executor-1".to_string());
        let task = active_graph
            .write()
            .await
            .pop_next_task(&executor.id)?
            .expect("job should have a task to assign");
        manager.record_task_reservations(&[(executor.id.clone(), task)]);

        let cancelled_tasks = Arc::new(AtomicUsize::new(0));
        let cancelled_tasks_for_abort = cancelled_tasks.clone();
        let manager_for_abort = manager.clone();
        let job_id_for_abort = job_id.clone();
        let abort = tokio::spawn(async move {
            let manager_for_cancel = manager_for_abort.clone();
            let job_id_for_cancel = job_id_for_abort.clone();
            manager_for_abort
                .abort_job(
                    &job_id_for_abort,
                    "test failure".to_string(),
                    move |tasks, slots| async move {
                        let status = manager_for_cancel
                            .get_job_status(&job_id_for_cancel)
                            .await?
                            .expect(
                                "aborted job should remain visible during cancellation",
                            );
                        assert!(
                            matches!(status.status, Some(Status::Failed(_))),
                            "job must be terminal before executor tasks are cancelled"
                        );
                        cancelled_tasks_for_abort.store(tasks.len(), Ordering::SeqCst);
                        assert_eq!(slots, vec![("executor-1".to_string(), 1)]);
                        Ok(())
                    },
                )
                .await
        });

        timeout(Duration::from_secs(1), state.save_started.notified())
            .await
            .expect("terminal save should start");
        assert_eq!(cancelled_tasks.load(Ordering::SeqCst), 1);
        assert_eq!(state.save_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(manager.running_job_number(), 0);

        let status = manager
            .get_job_status(&job_id)
            .await?
            .expect("failed job should remain visible during persistence");
        assert!(matches!(status.status, Some(Status::Failed(_))));
        let graph_guard = timeout(Duration::from_secs(1), active_graph.write())
            .await
            .expect("graph lock must not be held across persistence");
        drop(graph_guard);

        state.allow_save.notify_one();
        abort.await.expect("abort_job task should not panic")?;
        assert!(manager.get_active_execution_graph(&job_id).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn aborted_tasks_are_cancelled_when_terminal_save_fails() -> Result<()> {
        let (manager, state, job_id, active_graph) = setup_job(false).await?;
        let executor = mock_executor("executor-1".to_string());
        active_graph
            .write()
            .await
            .pop_next_task(&executor.id)?
            .expect("job should have a task to assign");
        state.failures_remaining.store(1, Ordering::SeqCst);

        let cancelled_tasks = Arc::new(AtomicUsize::new(0));
        let cancelled_tasks_for_abort = cancelled_tasks.clone();
        let manager_for_abort = manager.clone();
        let job_id_for_abort = job_id.clone();
        let abort = tokio::spawn(async move {
            manager_for_abort
                .abort_job(
                    &job_id_for_abort,
                    "test failure".to_string(),
                    move |tasks, _slots| async move {
                        cancelled_tasks_for_abort.store(tasks.len(), Ordering::SeqCst);
                        Ok(())
                    },
                )
                .await
        });
        timeout(Duration::from_secs(1), state.save_started.notified())
            .await
            .expect("terminal save should start");
        assert_eq!(cancelled_tasks.load(Ordering::SeqCst), 1);
        state.allow_save.notify_one();
        assert!(
            abort
                .await
                .expect("abort_job task should not panic")
                .is_err()
        );

        assert_eq!(cancelled_tasks.load(Ordering::SeqCst), 1);
        assert_eq!(state.save_attempts.load(Ordering::SeqCst), 1);
        assert!(manager.get_active_execution_graph(&job_id).is_none());
        assert_eq!(manager.running_job_number(), 0);
        Ok(())
    }
}

#[cfg(test)]
mod reservations_tests;
